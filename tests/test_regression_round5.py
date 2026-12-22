"""Round 5 regression tests covering Gates B and C (bindings, lifecycle, Muse, CLI/SDK/MCP)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import stat

from fastapi.testclient import TestClient
import httpx
from typer.testing import CliRunner

from stratosphere.adapters.meta_muse import MuseAdapter, MuseCliTransport
from stratosphere.adapters.openai_dots import DotsAdapter
from stratosphere.cli.main import app as cli_app
from stratosphere.client import StratosphereClient
from stratosphere.credentials import CredentialStore
from stratosphere.mcp import server as mcp_server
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
from stratosphere import service as svc


def _write_fake_muse_cli(path: Path, script_body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + script_body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


def test_duplicate_dots_binding_rejected_across_aliases_and_consumers(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-1", "channel": "default"}]})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    r1 = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="alias-1",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "key-1",
                    "consumer_id": "consumer-1",
                    "subscription_id": "sub-1",
                },
            )
        )
    )
    assert r1.success is True
    assert r1.verified is True

    # Different alias, different consumer_id, trailing slash URL -> SAME canonical binding!
    r2 = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="alias-2",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771/",
                    "bridge_api_key": "key-2",
                    "consumer_id": "consumer-2",
                    "subscription_id": "sub-1",
                },
            )
        )
    )
    assert r2.success is False
    assert r2.error_code == "duplicate_binding"
    assert len(reg.list_accounts(Provider.OPENAI_DOTS)) == 1
    reg.close()


def test_untrusted_remote_bridge_rejected_fail_closed(tmp_path, monkeypatch):
    monkeypatch.delenv("STRATOSPHERE_DOTS_TRUSTED_ORIGINS", raising=False)
    monkeypatch.delenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", raising=False)
    monkeypatch.setenv("STRATOSPHERE_TRUSTED_BRIDGES_FILE", str(tmp_path / "nonexistent.json"))
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds)

    res = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="evil",
                credentials={
                    "bridge_url": "https://unapproved.attacker.example",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "s",
                },
            )
        )
    )
    assert res.success is False
    assert res.error_code == "untrusted_bridge_destination"
    reg.close()


def test_timeout_persists_indeterminate_not_pending_or_failed(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-t", "channel": "default"}]})
        if request.url.path == "/api/messages":
            raise httpx.ReadTimeout("timed out")
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="t",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-t",
                },
            )
        )
    )
    assert auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hello")))
    assert receipt.accepted is False
    assert receipt.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert receipt.error_code == "transport_timeout"

    op = reg.get_operation(receipt.local_request_id)
    assert op is not None
    assert op["status"] == OperationStatus.INDETERMINATE_DELIVERY.value
    reg.close()


def test_unsupported_attachments_persisted_and_rejected(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-u", "channel": "default"}]})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="u",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-u",
                },
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi", attachments=["a.png"])))
    assert receipt.accepted is False
    assert receipt.status == OperationStatus.UNSUPPORTED.value
    op = reg.get_operation(receipt.local_request_id)
    assert op["status"] == OperationStatus.UNSUPPORTED.value
    reg.close()


def test_mismatched_response_subscription_and_redirect_rejected(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    mode = {"case": "mismatch"}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-m", "channel": "default"}]})
        if request.url.path == "/api/messages":
            if mode["case"] == "mismatch":
                return httpx.Response(202, json={"request_id": "r1", "subscription_id": "sub-OTHER", "channel": "default"})
            return httpx.Response(302, headers={"Location": "https://other.example"})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="m",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-m",
                },
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    r1 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi")))
    assert r1.accepted is False
    assert r1.error_code == "mismatched_subscription_id"

    mode["case"] = "redirect"
    r2 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi")))
    assert r2.accepted is False
    assert r2.error_code == "unexpected_redirect"
    reg.close()


def test_account_deletion_during_in_flight_dispatch_does_not_recreate_state(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    acc_box = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-d", "channel": "default"}]})
        if request.url.path == "/api/messages":
            # Simulate account deleted while HTTP dispatch is in-flight
            reg.delete_account(acc_box["account_id"])
            return httpx.Response(202, json={"request_id": "req-late", "subscription_id": "sub-d", "channel": "default"})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="d",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-d",
                },
            )
        )
    )
    acc_box["account_id"] = auth.account_id
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="in-flight")))
    assert receipt.accepted is False
    assert receipt.status == OperationStatus.REVOKED.value
    assert receipt.error_code == "account_deleted"
    assert reg.get_account(auth.account_id) is None
    assert reg.get_operation(receipt.local_request_id) is None
    reg.close()


def test_muse_synthetic_cookie_not_connected_and_arbitrary_path_rejected(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(tmp_path / "muse-profiles"))
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ma = MuseAdapter(reg, creds)

    # Synthetic cookie without trusted profile -> NOT connected, NOT verified, cannot dispatch
    auth = asyncio.run(ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="m", credentials={"cookie": "fake=1"})))
    assert auth.verified is False
    agent = asyncio.run(ma.discover_agents(auth.account_id))[0].agent_id
    h = asyncio.run(ma.health(agent))
    assert h.connected is False
    receipt = asyncio.run(ma.send(SendRequest(agent_id=agent, content="hi")))
    assert receipt.accepted is False
    assert receipt.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value

    # Arbitrary filesystem path rejected
    bad_path = asyncio.run(
        ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="bad", credentials={"muse_config_dir": "/tmp/evil"}))
    )
    assert bad_path.success is False
    assert bad_path.error_code == "untrusted_profile_path"
    reg.close()


def test_muse_cli_transport_real_interface_and_invalid_output_rejection(tmp_path, monkeypatch):
    profiles_dir = tmp_path / "muse-profiles"
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(profiles_dir))

    fake_cli = _write_fake_muse_cli(
        tmp_path / "fake-muse-cli",
        """
import json, os, sys
cmd = sys.argv[1] if len(sys.argv) > 1 else ""
home = os.environ.get("HOME", "")
if os.environ.get("FAKE_MUSE_BAD_OUTPUT") == "1" and cmd == "send":
    print("not json garbage")
    sys.exit(0)
if cmd == "status":
    print(json.dumps({"vm_id": "vm-muse-001", "sessions": 2, "unread": 0, "identity": {"name": "Muse", "home": home}}))
elif cmd == "send":
    text = sys.argv[2]
    print(json.dumps({"sent": True, "stream": 42, "reply": {"seq": 7, "role": "assistant", "message_id": "m-7", "text": f"MUSE_REPLY: {text}"}}))
elif cmd == "history":
    print(json.dumps([{"seq": 6, "role": "user", "message_id": "m-6", "text": "ping"}, {"seq": 7, "role": "assistant", "message_id": "m-7", "text": "MUSE_REPLY: ping"}]))
elif cmd == "threads":
    print(json.dumps([{"session_id": "th-1", "title": "Main", "thread": False}]))
else:
    sys.exit(2)
""",
    )
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fake_cli))

    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ma = MuseAdapter(reg, creds)

    auth = asyncio.run(
        ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="muse-primary", credentials={"muse_profile": "primary"}))
    )
    assert auth.success is True
    assert auth.verified is True
    assert auth.identity.external_account_id == "vm-muse-001"

    # Duplicate profile binding rejected
    dup = asyncio.run(
        ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="muse-dup", credentials={"muse_profile": "primary"}))
    )
    assert dup.success is False
    assert dup.error_code == "duplicate_binding"

    agent = asyncio.run(ma.discover_agents(auth.account_id))[0].agent_id
    h = asyncio.run(ma.health(agent))
    assert h.connected is True
    assert h.details["vm_id"] == "vm-muse-001"

    receipt = asyncio.run(ma.send(SendRequest(agent_id=agent, content="ping", wait=True, timeout_s=10)))
    assert receipt.accepted is True
    assert receipt.status == OperationStatus.RESPONSE_RECEIVED.value
    assert receipt.reply == "MUSE_REPLY: ping"
    assert receipt.native_message_id == "m-7"

    hist = asyncio.run(ma.history(HistoryRequest(agent_id=agent, limit=10)))
    assert len(hist.messages) == 2
    assert hist.messages[1].content == "MUSE_REPLY: ping"

    convs = asyncio.run(ma.conversations(ConversationRequest(agent_id=agent)))
    assert len(convs.conversations) == 1
    assert convs.conversations[0].conversation_id == "th-1"

    # Malformed output after send classified as indeterminate_delivery (not accepted)
    monkeypatch.setenv("FAKE_MUSE_BAD_OUTPUT", "1")
    bad_send = asyncio.run(ma.send(SendRequest(agent_id=agent, content="bad")))
    assert bad_send.accepted is False
    assert bad_send.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert bad_send.error_code == "muse_invalid_json"
    reg.close()


def test_cli_sdk_and_mcp_end_to_end(tmp_path, monkeypatch):
    db_path = tmp_path / "e2e.db"
    sec_dir = tmp_path / "e2e-sec"
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))

    # Exercise CLI login (unverified bridge binding), doctor, accounts redaction, and nonzero exit on rejected send
    runner = CliRunner()
    res_login = runner.invoke(
        cli_app,
        ["login", "openai-dots", "--alias", "cli-dot", "--json"],
        input=json.dumps({
            "bridge_url": "http://127.0.0.1:19999",
            "bridge_api_key": "test-key",
            "consumer_id": "consumer-cli",
            "subscription_id": "sub-cli",
            "channel": "default",
        }),
    )
    assert res_login.exit_code == 0, res_login.output
    login_data = json.loads(res_login.output)
    assert login_data["verified"] is False
    assert login_data["identity"]["credential_ref"] is None

    res_agents = runner.invoke(cli_app, ["agents", "--json"])
    assert res_agents.exit_code == 0
    agent_id = json.loads(res_agents.output)[0]["agent_id"]

    # Rejected send MUST exit nonzero
    res_send = runner.invoke(cli_app, ["send", agent_id, "hello", "--json"])
    assert res_send.exit_code != 0
    send_data = json.loads(res_send.output)
    assert send_data["accepted"] is False
    assert send_data["status"] == OperationStatus.REJECTED_BEFORE_DISPATCH.value

    res_doc = runner.invoke(cli_app, ["doctor", "--json"])
    assert res_doc.exit_code == 0
    doc_data = json.loads(res_doc.output)
    assert "dots_bridge_cmd" not in doc_data
    assert len(doc_data["bindings"]) == 1

    # Exercise HTTP API + StratosphereClient SDK + MCP against isolated registry
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    monkeypatch.setattr(svc, "REGISTRY", reg)
    monkeypatch.setattr(svc, "CREDS", creds)
    monkeypatch.setattr(svc, "ADAPTERS", svc.adapters(reg, creds))
    monkeypatch.setattr(mcp_server, "REGISTRY", reg)
    monkeypatch.setattr(mcp_server, "CREDS", creds)

    tc = TestClient(svc.app)

    def _tc_handler(req: httpx.Request) -> httpx.Response:
        r = tc.request(req.method, str(req.url), headers=dict(req.headers), content=req.content)
        return httpx.Response(r.status_code, headers=dict(r.headers), content=r.content)

    sdk = StratosphereClient(base_url="http://testserver", transport=httpx.MockTransport(_tc_handler))
    accs = sdk.list_accounts()
    assert len(accs) == 1
    assert accs[0]["credential_ref"] is None

    # Result retrieval on the rejected operation works through SDK and MCP
    sdk_res = sdk.result(agent_id, send_data["local_request_id"])
    assert sdk_res["status"] == OperationStatus.REJECTED_BEFORE_DISPATCH.value

    mcp_res = json.loads(mcp_server.get_result(agent_id, send_data["local_request_id"]))
    assert mcp_res["status"] == OperationStatus.REJECTED_BEFORE_DISPATCH.value
    reg.close()
