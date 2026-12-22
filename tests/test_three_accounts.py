"""Three-account OpenAI Dots isolation and synthetic bridge integration tests.

Proves:
1. Three distinct bridge identities (personal, business-1, business-2).
2. Three distinct subscriptions and channels.
3. No cross-account access or duplicate binding theft.
4. Correct subscription/channel binding enforcement.
5. Correlated dispatch and response retrieval across all three accounts.
6. Restart recovery with full persistence of identities, credentials, and operations.
7. Legacy session_token/cookie enrollment is rejected without persisting credentials.
"""

from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from stratosphere.adapters.openai_dots import DotsAdapter
from stratosphere.credentials import CredentialStore
from stratosphere.models import AuthRequest, OperationStatus, Provider, SendRequest, VerificationState
from stratosphere.registry import Registry


class _SyntheticDotsBridge:
    """In-memory synthetic Dots Bridge instance representing one isolated bridge process."""

    def __init__(self, *, bridge_id: str, api_key: str, subscription_id: str, channel: str):
        self.bridge_id = bridge_id
        self.api_key = api_key
        self.subscription_id = subscription_id
        self.channel = channel
        self.messages: dict[str, dict] = {}
        self.counter = 0

    def handler(self, request: httpx.Request) -> httpx.Response:
        if request.headers.get("authorization") != f"Bearer {self.api_key}":
            return httpx.Response(401, json={"error": "unauthorized"})

        path = request.url.path
        if request.method == "GET" and path == "/api/subscriptions":
            return httpx.Response(
                200,
                json={
                    "subscriptions": [
                        {
                            "id": self.subscription_id,
                            "channel": self.channel,
                            "expires_at": "2099-01-01T00:00:00Z",
                        }
                    ]
                },
            )

        if request.method == "POST" and path == "/api/messages":
            body = json.loads(request.content.decode("utf-8"))
            if body.get("subscription_id") != self.subscription_id:
                return httpx.Response(400, json={"code": "wrong_subscription"})
            if body.get("channel") != self.channel:
                return httpx.Response(400, json={"code": "wrong_channel"})
            self.counter += 1
            req_id = f"{self.bridge_id}-req-{self.counter}"
            evt_id = f"{self.bridge_id}-evt-{self.counter}"
            corr = (body.get("metadata") or {}).get("correlation_id") or ""
            reply_text = f"[{self.bridge_id}:{self.subscription_id}] echo:{body.get('text', '')} corr:{corr}"
            self.messages[req_id] = {
                "request_id": req_id,
                "event_id": evt_id,
                "subscription_id": self.subscription_id,
                "channel": self.channel,
                "delivery_status": "delivered",
                "reply_status": "replied",
                "reply": reply_text,
            }
            return httpx.Response(
                202,
                json={
                    "request_id": req_id,
                    "event_id": evt_id,
                    "subscription_id": self.subscription_id,
                    "channel": self.channel,
                    "delivery_status": "queued",
                    "reply_status": "pending",
                },
            )

        if request.method == "GET" and path.startswith("/api/messages/") and path.endswith("/responses"):
            req_id = path[len("/api/messages/") : -len("/responses")]
            rec = self.messages.get(req_id)
            if not rec:
                return httpx.Response(404, json={"error": "not_found"})
            return httpx.Response(
                200,
                json={
                    "messages": [
                        {
                            "id": f"msg-{req_id}",
                            "request_id": req_id,
                            "text": rec["reply"],
                        }
                    ]
                },
            )

        if request.method == "GET" and path.startswith("/api/messages/"):
            req_id = path[len("/api/messages/") :]
            rec = self.messages.get(req_id)
            if not rec:
                return httpx.Response(404, json={"error": "not_found"})
            return httpx.Response(200, json=rec)

        return httpx.Response(404, json={"error": "not_found"})


def test_three_accounts_synthetic_bridges_isolation_and_restart_recovery(tmp_path):
    db_path = tmp_path / "three.db"
    sec_dir = tmp_path / "threesec"

    specs = [
        ("personal", "http://127.0.0.1:18781", "key-personal-001", "sub-personal", "chan-personal"),
        ("business-1", "http://127.0.0.1:18782", "key-business1-002", "sub-business-1", "chan-biz1"),
        ("business-2", "http://127.0.0.1:18783", "key-business2-003", "sub-business-2", "chan-biz2"),
    ]
    bridges = {
        url: _SyntheticDotsBridge(bridge_id=alias, api_key=key, subscription_id=sub, channel=chan)
        for alias, url, key, sub, chan in specs
    }

    def transport_factory(base_url: str) -> httpx.AsyncBaseTransport:
        return httpx.MockTransport(bridges[base_url].handler)

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    ad = DotsAdapter(reg, creds, http_transport_factory=transport_factory)

    # 0. Legacy session_token/cookie enrollment must be rejected without creating accounts or storing tokens
    for legacy_payload in (
        {"session_token": "tok-legacy"},
        {"cookie": "sess=legacy"},
        {"access_token": "at-legacy"},
    ):
        legacy_res = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.OPENAI_DOTS, alias="legacy", credentials=legacy_payload)))
        assert legacy_res.success is False
        assert legacy_res.error_code == "legacy_credentials_unsupported"
    assert reg.list_accounts(Provider.OPENAI_DOTS) == []

    # 1 & 2. Enroll 3 distinct bridge instances with 3 distinct subscriptions
    enrolled: dict[str, tuple[str, str]] = {}
    for alias, url, key, sub, chan in specs:
        res = asyncio.run(
            ad.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias=alias,
                    credentials={
                        "bridge_url": url,
                        "bridge_api_key": key,
                        "consumer_id": f"consumer-{alias}",
                        "subscription_id": sub,
                        "channel": chan,
                        "bridge_instance_id": f"bridge-{alias}",
                    },
                )
            )
        )
        assert res.success and res.verified, f"Failed to verify {alias}: {res}"
        assert res.identity is not None
        assert res.identity.verification_status == VerificationState.SUBSCRIPTION_VERIFIED.value
        agents = asyncio.run(ad.discover_agents(res.account_id))
        assert len(agents) == 1
        enrolled[alias] = (res.account_id, agents[0].agent_id)

    accounts = reg.list_accounts(Provider.OPENAI_DOTS)
    assert len(accounts) == 3
    assert len({a.account_id for a in accounts}) == 3
    assert len({a.binding_id for a in accounts}) == 3
    assert len({a.bridge_instance_id for a in accounts}) == 3
    for a in accounts:
        stored = creds.get(a.credential_ref)
        assert stored is not None
        assert "token" not in stored
        assert "session_token" not in stored
        assert "cookie" not in stored

    # 3. Duplicate binding across accounts is rejected
    dup_res = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="personal-dup",
                credentials={
                    "bridge_url": specs[0][1],
                    "bridge_api_key": specs[0][2],
                    "consumer_id": "consumer-dup",
                    "subscription_id": specs[0][3],
                    "channel": specs[0][4],
                },
            )
        )
    )
    assert dup_res.success is False
    assert dup_res.error_code == "duplicate_binding"

    # 4. Channel binding mismatch is definitively rejected
    _, personal_agent = enrolled["personal"]
    bad_chan = asyncio.run(
        ad.send(SendRequest(agent_id=personal_agent, content="hi", channel="chan-biz1"))
    )
    assert bad_chan.accepted is False
    assert bad_chan.status == OperationStatus.DEFINITIVELY_FAILED.value
    assert bad_chan.error_code == "channel_binding_mismatch"

    # 5. Correlated dispatch and response retrieval for all three accounts independently
    op_ids: dict[str, str] = {}
    for alias, _url, _key, sub, chan in specs:
        acct_id, ag_id = enrolled[alias]
        corr = f"corr-{alias}-42"
        receipt = asyncio.run(
            ad.send(
                SendRequest(
                    agent_id=ag_id,
                    content=f"hello-{alias}",
                    channel=chan,
                    correlation_id=corr,
                    wait=True,
                    timeout_s=5,
                )
            )
        )
        assert receipt.accepted is True
        assert receipt.status == OperationStatus.RESPONSE_RECEIVED.value
        assert receipt.reply is not None
        assert f"[{alias}:{sub}]" in receipt.reply
        assert corr in receipt.reply
        op_ids[alias] = receipt.local_request_id

    # Cross-account operation retrieval MUST fail closed with PermissionError
    with pytest.raises(PermissionError):
        asyncio.run(ad.get_result(enrolled["business-1"][1], op_ids["personal"]))
    with pytest.raises(PermissionError):
        asyncio.run(ad.get_result(enrolled["business-2"][1], op_ids["business-1"]))

    reg.close()

    # 6. Restart recovery: reopen Registry + CredentialStore + DotsAdapter from disk
    reg2 = Registry(db_path=db_path)
    creds2 = CredentialStore(store_dir=sec_dir)
    ad2 = DotsAdapter(reg2, creds2, http_transport_factory=transport_factory)

    assert len(reg2.list_accounts(Provider.OPENAI_DOTS)) == 3
    for alias, _url, _key, sub, chan in specs:
        acct_id, ag_id = enrolled[alias]
        # Previous correlated result is still readable after restart
        prev = asyncio.run(ad2.get_result(ag_id, op_ids[alias]))
        assert prev.status == OperationStatus.RESPONSE_RECEIVED.value
        assert f"[{alias}:{sub}]" in (prev.reply or "")

        # Health check and fresh dispatch still work after restart
        health = asyncio.run(ad2.health(ag_id))
        assert health.connected is True
        fresh = asyncio.run(
            ad2.send(
                SendRequest(
                    agent_id=ag_id,
                    content=f"post-restart-{alias}",
                    channel=chan,
                    correlation_id=f"restart-{alias}",
                    wait=True,
                    timeout_s=5,
                )
            )
        )
        assert fresh.status == OperationStatus.RESPONSE_RECEIVED.value
        assert f"post-restart-{alias}" in (fresh.reply or "")
    reg2.close()
