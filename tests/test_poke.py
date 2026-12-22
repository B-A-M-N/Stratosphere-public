"""Bidirectional Poke adapter and MCP callback contract tests."""

from __future__ import annotations

import asyncio
import json

from fastapi.testclient import TestClient
import httpx
import pytest

from stratosphere.adapters.poke import PokeAdapter, create_poke_mcp_callback_app
from stratosphere.credentials import CredentialStore
from stratosphere.models import AuthRequest, NativeOperationRequest, OperationStatus, Provider, SendRequest, VerificationState
from stratosphere.registry import Registry


@pytest.fixture
def reg(tmp_path):
    r = Registry(db_path=tmp_path / "t.db")
    yield r
    r.close()


@pytest.fixture
def creds(tmp_path):
    return CredentialStore(store_dir=tmp_path / "sec")


def test_poke_enroll_and_bidirectional_mcp_callback(reg, creds):
    sent_payloads = []

    def poke_api_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/user/profile":
            if request.headers.get("Authorization") == "Bearer pk-valid":
                return httpx.Response(200, json={"id": "poke-user-1", "name": "Test Owner", "email": "owner@example.com"})
            return httpx.Response(401, json={"error": "unauthorized"})
        if request.method == "POST" and request.url.path == "/api/v1/inbound/api-message":
            sent_payloads.append(json.loads(request.read().decode()))
            return httpx.Response(200, json={"success": True, "id": "poke-msg-1"})
        if request.method == "POST" and request.url.path == "/api/v1/webhooks":
            return httpx.Response(200, json={"triggerId": "wh-1", "webhookUrl": "https://poke.com/wh/1", "webhookToken": "tok"})
        return httpx.Response(404)

    adapter = PokeAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(poke_api_handler))

    # 1. Invalid key rejected
    bad = asyncio.run(adapter.authenticate(AuthRequest(provider=Provider.POKE, alias="bad", credentials={"api_key": "pk-bad"})))
    assert bad.success is False
    assert bad.error_code == "poke_unauthorized"

    # 2. Valid key verified via /user/profile
    res = asyncio.run(adapter.authenticate(AuthRequest(provider=Provider.POKE, alias="p", credentials={"api_key": "pk-valid"})))
    assert res.success is True
    assert res.verified is True
    assert res.identity.external_account_id == "poke-user-1"

    # 3. Duplicate Poke account rejected
    dup = asyncio.run(adapter.authenticate(AuthRequest(provider=Provider.POKE, alias="p2", credentials={"api_key": "pk-valid"})))
    assert dup.success is False
    assert dup.error_code == "duplicate_binding"

    agents = asyncio.run(adapter.discover_agents(res.account_id))
    agent_id = agents[0].agent_id

    # 4. Health check uses /user/profile
    h = asyncio.run(adapter.health(agent_id))
    assert h.connected is True

    # 5. Send message and deliver correlated reply via JSON-RPC 2.0 MCP callback app
    receipt = asyncio.run(adapter.send(SendRequest(agent_id=agent_id, content="hello poke")))
    assert receipt.accepted is True
    assert receipt.status == OperationStatus.DELIVERY_OBSERVED.value
    assert receipt.native_message_id == "poke-msg-1"
    assert receipt.local_request_id in sent_payloads[0]["message"]

    cb_app = create_poke_mcp_callback_app(reg, creds)
    cb_client = TestClient(cb_app)
    cb_token = creds.get(res.identity.credential_ref)["callback_token"]

    # Unauthorized callback rejected
    unauth = cb_client.post(
        f"/v1/callbacks/poke/{res.account_id}/mcp",
        headers={"Authorization": "Bearer wrong-token"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
    )
    assert unauth.status_code == 401

    # Authorized tools/list exposes reply_to_stratosphere
    tools_resp = cb_client.post(
        f"/v1/callbacks/poke/{res.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
    )
    assert tools_resp.status_code == 200
    tool_names = [t["name"] for t in tools_resp.json()["result"]["tools"]]
    assert "reply_to_stratosphere" in tool_names

    # Authorized reply_to_stratosphere delivers correlated reply
    reply_resp = cb_client.post(
        f"/v1/callbacks/poke/{res.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "reply_to_stratosphere",
                "arguments": {"local_request_id": receipt.local_request_id, "text": "Poke reply here!"},
            },
        },
    )
    assert reply_resp.status_code == 200
    assert reply_resp.json()["result"].get("isError") is not True

    # Correlated get_result & wait_result return the reply
    got = asyncio.run(adapter.get_result(agent_id, receipt.local_request_id))
    assert got.status == OperationStatus.RESPONSE_RECEIVED.value
    assert got.reply == "Poke reply here!"

    waited = asyncio.run(adapter.wait_result(agent_id, receipt.local_request_id, timeout_s=2))
    assert waited.reply == "Poke reply here!"

    # Native webhook creation works
    wh = asyncio.run(
        adapter.invoke_native(
            NativeOperationRequest(
                agent_id=agent_id,
                operation="create_webhook",
                params={"condition": "deploy failed", "action": "summarize"},
            )
        )
    )
    assert wh.success is True
    assert wh.native_id == "wh-1"
