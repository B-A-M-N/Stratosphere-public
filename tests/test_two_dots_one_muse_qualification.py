"""Local qualification suite for two OpenAI Dot bindings + one Meta Muse fixture.

Covers adapter, HTTP API (including operator vs narrowly scoped dispatch tokens and
binding disablement), and CLI entry points without sending live provider messages.
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any, Optional

from cryptography.fernet import Fernet
from dots_bridge.app import create_app
from dots_bridge.bridge import DotsBridge
from dots_bridge.config import Settings
from fastapi.testclient import TestClient
import httpx
from typer.testing import CliRunner

import stratosphere.cli.main as cli_mod
import stratosphere.service as svc_mod
from stratosphere.adapters.meta_muse import MuseAdapter, MuseTransport
from stratosphere.adapters.openai_dots import DotsAdapter, IndeterminateTransportError
from stratosphere.client import StratosphereClient
from stratosphere.credentials import CredentialStore
from stratosphere.models import (
    AuthRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VerificationState,
)
from stratosphere.registry import Registry


class FakeMuseTransport(MuseTransport):
    """Controlled Muse fixture supporting normal replies, malformed responses, and call counting."""

    def __init__(self, vm_id: str, *, mode: str = "ok"):
        self.vm_id = vm_id
        self.mode = mode
        self.send_calls: list[dict[str, Any]] = []
        self.history_calls: int = 0
        self.status_calls: int = 0
        self._seq = 10
        self._messages: list[dict[str, Any]] = []

    async def status(self, timeout: int = 15) -> dict[str, Any]:
        self.status_calls += 1
        return {"vm_id": self.vm_id, "sessions": 1, "unread": 0}

    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        conversation_id: Optional[str] = None,
        timeout: int = 60,
        wait: bool = False,
    ) -> dict[str, Any]:
        self.send_calls.append({"account_id": account_id, "agent_id": agent_id, "content": content})
        if self.mode == "malformed_no_id":
            # Simulates a broken CLI returning accepted=True with reply text but NO provider message_id
            return {
                "accepted": True,
                "native_execution_id": None,
                "native_message_id": None,
                "conversation_id": conversation_id,
                "reply": "uncorrelated reply without id",
            }
        if self.mode == "timeout":
            raise IndeterminateTransportError("muse_cli_timeout", "muse-cli timed out")

        self._seq += 1
        msg_id = f"muse-msg-{self._seq}"
        reply_text = f"MUSE-REPLY[{self.vm_id}]: {content}"
        self._messages.append(
            {
                "seq": self._seq,
                "role": "assistant",
                "event_name": "message.assistant",
                "status": "completed",
                "message_id": msg_id,
                "text": reply_text,
            }
        )
        return {
            "accepted": True,
            "native_execution_id": f"stream-{self._seq}",
            "native_message_id": msg_id,
            "conversation_id": conversation_id,
            "reply": reply_text if wait else None,
        }

    async def history(
        self,
        account_id: str,
        agent_id: str,
        conversation_id: Optional[str] = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        self.history_calls += 1
        return {"messages": list(self._messages[-limit:])}

    async def threads(self, timeout: int = 30) -> list[dict[str, Any]]:
        return [{"session_id": "thread-main", "title": "Main"}]


async def _setup_two_dots_and_muse(tmp_path: Path, monkeypatch):
    """Spin up two real upstream DotsBridge ASGI instances + one Muse fixture."""
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(tmp_path / "state"))
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(tmp_path / "state" / "muse"))
    (tmp_path / "state" / "muse" / "primary").mkdir(parents=True, exist_ok=True)

    specs = [
        ("doobie", 8781, "sub-doobie", "default"),
        ("dot-reviewer", 8782, "sub-reviewer", "review"),
    ]
    bridges: dict[str, DotsBridge] = {}
    settings_map: dict[str, Settings] = {}
    transports: dict[str, httpx.ASGITransport] = {}
    delivered: dict[str, list[dict[str, Any]]] = {name: [] for name, _, _, _ in specs}
    http_get_counts: dict[str, int] = {name: 0 for name, _, _, _ in specs}

    def make_webhook(name: str, box: list[DotsBridge]):
        async def webhook_post(url: str, body: bytes, headers: dict[str, str]):
            payload = json.loads(body.decode("utf-8"))
            data = payload.get("data", {})
            delivered[name].append(data)
            req_id = data.get("request_id")
            if req_id and box:
                await box[0].reply_to_app(req_id, f"DOT-REPLY[{name}]: {data.get('text')}")
            return httpx.Response(200, json={"ok": True})

        return webhook_post

    class CountingASGITransport(httpx.ASGITransport):
        def __init__(self, app, name: str):
            super().__init__(app=app)
            self._inst_name = name

        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.method == "GET" and "/api/messages/" in request.url.path:
                http_get_counts[self._inst_name] += 1
            return await super().handle_async_request(request)

    reg_path = tmp_path / "state" / "stratosphere.db"
    sec_path = tmp_path / "state" / "secrets"
    reg = Registry(db_path=reg_path)
    creds = CredentialStore(store_dir=sec_path)

    for idx, (name, port, sub_id, channel) in enumerate(specs):
        url = f"http://127.0.0.1:{port}"
        s = Settings(
            owner_key=f"owner-{idx}-" + "o" * 30,
            api_key=f"apikey-{idx}-" + "k" * 30,
            storage_key=Fernet.generate_key().decode(),
            db_path=tmp_path / f"{name}.sqlite3",
            public_base_url=url,
            port=port,
            worker_interval_seconds=0.05,
        )
        box: list[DotsBridge] = []
        b = DotsBridge(s, webhook_post=make_webhook(name, box))
        box.append(b)
        await b.initialize()
        await b.store.save_subscription(
            {
                "id": sub_id,
                "owner": s.owner_user_id,
                "channel": channel,
                "destination": {"url": f"https://receiver-{name}.invalid/hook", "secret": "whsec_" + "s" * 32},
                "expires_at": time.time() + 3600,
                "verified_at": time.time(),
            }
        )
        await b.start()
        app = create_app(s, bridge=b, start_worker=False)
        bridges[name] = b
        settings_map[name] = s
        transports[url] = CountingASGITransport(app, name)

    muse_transport = FakeMuseTransport(vm_id="vm-muse-pilot-01")
    dots_adapter = DotsAdapter(reg, creds, http_transport_factory=lambda u: transports.get(u))
    muse_adapter = MuseAdapter(reg, creds, transport_factory=lambda _acc_id: muse_transport)

    enrolled: dict[str, tuple[str, str]] = {}
    for name, port, sub_id, channel in specs:
        res = await dots_adapter.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias=name,
                credentials={
                    "bridge_url": f"http://127.0.0.1:{port}",
                    "bridge_api_key": settings_map[name].api_key,
                    "consumer_id": f"consumer-{name}",
                    "subscription_id": sub_id,
                    "channel": channel,
                },
            )
        )
        assert res.success is True and res.verified is True
        ag = (await dots_adapter.discover_agents(res.account_id))[0]
        enrolled[name] = (res.account_id, ag.agent_id)

    muse_auth = await muse_adapter.authenticate(
        AuthRequest(
            provider=Provider.META_MUSE,
            alias="muse-proposer",
            credentials={"muse_profile": "primary"},
        )
    )
    assert muse_auth.success is True and muse_auth.verified is True
    muse_ag = (await muse_adapter.discover_agents(muse_auth.account_id))[0]
    enrolled["muse"] = (muse_auth.account_id, muse_ag.agent_id)

    return {
        "reg": reg,
        "creds": creds,
        "reg_path": reg_path,
        "sec_path": sec_path,
        "bridges": bridges,
        "settings_map": settings_map,
        "transports": transports,
        "delivered": delivered,
        "http_get_counts": http_get_counts,
        "muse_transport": muse_transport,
        "dots_adapter": dots_adapter,
        "muse_adapter": muse_adapter,
        "enrolled": enrolled,
    }


def test_two_dots_plus_muse_end_to_end_contract(tmp_path, monkeypatch):
    """Covers distinct replies, wrong-account denial before provider contact, expired
    subscription fail-closed, malformed Muse rejection, dedup, ambiguous timeout not resent,
    restart lookup preservation, and independent disablement.
    """

    async def main():
        env = await _setup_two_dots_and_muse(tmp_path, monkeypatch)
        reg: Registry = env["reg"]
        creds: CredentialStore = env["creds"]
        bridges: dict[str, DotsBridge] = env["bridges"]
        dots_adapter: DotsAdapter = env["dots_adapter"]
        muse_adapter: MuseAdapter = env["muse_adapter"]
        muse_transport: FakeMuseTransport = env["muse_transport"]
        enrolled = env["enrolled"]

        try:
            doobie_acc, doobie_ag = enrolled["doobie"]
            rev_acc, rev_ag = enrolled["dot-reviewer"]
            muse_acc, muse_ag = enrolled["muse"]

            # 1. Distinct correlated replies across all three agents
            r_doobie = await dots_adapter.send(
                SendRequest(agent_id=doobie_ag, content="nonce-doobie-1", idempotency_key="idem-d1", wait=True, timeout_s=10)
            )
            r_rev = await dots_adapter.send(
                SendRequest(agent_id=rev_ag, content="nonce-rev-1", idempotency_key="idem-r1", wait=True, timeout_s=10)
            )
            r_muse = await muse_adapter.send(
                SendRequest(agent_id=muse_ag, content="nonce-muse-1", wait=True, timeout_s=10)
            )
            assert r_doobie.status == OperationStatus.RESPONSE_RECEIVED.value
            assert r_doobie.reply == "DOT-REPLY[doobie]: nonce-doobie-1"
            assert r_rev.status == OperationStatus.RESPONSE_RECEIVED.value
            assert r_rev.reply == "DOT-REPLY[dot-reviewer]: nonce-rev-1"
            assert r_muse.status == OperationStatus.RESPONSE_RECEIVED.value
            assert r_muse.reply == "MUSE-REPLY[vm-muse-pilot-01]: nonce-muse-1"

            # 2. Wrong-account lookup denied BEFORE contacting any provider
            before_doobie_gets = env["http_get_counts"]["doobie"]
            before_rev_gets = env["http_get_counts"]["dot-reviewer"]
            before_muse_hist = muse_transport.history_calls

            denied_dot = False
            try:
                await dots_adapter.get_result(rev_ag, r_doobie.local_request_id)
            except PermissionError:
                denied_dot = True
            assert denied_dot is True
            assert env["http_get_counts"]["doobie"] == before_doobie_gets
            assert env["http_get_counts"]["dot-reviewer"] == before_rev_gets

            denied_muse = False
            try:
                await muse_adapter.get_result(muse_ag, r_doobie.local_request_id)
            except PermissionError:
                denied_muse = True
            assert denied_muse is True
            assert muse_transport.history_calls == before_muse_hist

            # 3. Duplicate submission deduped by idempotency key on Dots
            r_doobie_dup = await dots_adapter.send(
                SendRequest(agent_id=doobie_ag, content="nonce-doobie-1", idempotency_key="idem-d1")
            )
            assert r_doobie_dup.local_request_id == r_doobie.local_request_id
            assert len(env["delivered"]["doobie"]) == 1

            # 4. Expired subscription fails closed (no fallback to default or another subscription)
            await bridges["dot-reviewer"].store.save_subscription(
                {
                    "id": "sub-expired",
                    "owner": env["settings_map"]["dot-reviewer"].owner_user_id,
                    "channel": "review",
                    "destination": {"url": "https://receiver-exp.invalid/hook", "secret": "whsec_" + "x" * 32},
                    "expires_at": time.time() - 120,
                    "verified_at": time.time() - 3600,
                }
            )
            exp_auth = await dots_adapter.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias="dot-expired",
                    credentials={
                        "bridge_url": "http://127.0.0.1:8782",
                        "bridge_api_key": env["settings_map"]["dot-reviewer"].api_key,
                        "consumer_id": "consumer-expired",
                        "subscription_id": "sub-expired",
                        "channel": "review",
                    },
                )
            )
            assert exp_auth.verified is False
            assert exp_auth.error_code in ("subscription_expired", "subscription_not_found")
            exp_ag = (await dots_adapter.discover_agents(exp_auth.account_id))[0].agent_id
            exp_send = await dots_adapter.send(SendRequest(agent_id=exp_ag, content="must fail closed"))
            assert exp_send.accepted is False
            assert exp_send.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value
            reg.delete_account(exp_auth.account_id)

            # 5. Malformed Muse success (missing native message_id) is NOT accepted as RESPONSE_RECEIVED
            muse_transport.mode = "malformed_no_id"
            r_malformed = await muse_adapter.send(
                SendRequest(agent_id=muse_ag, content="malformed-check", wait=True, timeout_s=5)
            )
            assert r_malformed.status != OperationStatus.RESPONSE_RECEIVED.value
            reg.abandon_operation_local(r_malformed.local_request_id, reason="test_cleanup")

            # 6. Ambiguous timeout persisted as indeterminate_delivery and blocks blind resend
            muse_transport.mode = "timeout"
            sends_before = len(muse_transport.send_calls)
            r_timeout = await muse_adapter.send(
                SendRequest(agent_id=muse_ag, content="ambiguous-timeout", wait=True, timeout_s=5)
            )
            assert r_timeout.status == OperationStatus.INDETERMINATE_DELIVERY.value
            assert len(muse_transport.send_calls) == sends_before + 1

            # Second send without explicit override MUST fail closed without re-dispatching
            muse_transport.mode = "ok"
            r_blocked = await muse_adapter.send(SendRequest(agent_id=muse_ag, content="blind-retry"))
            assert r_blocked.accepted is False
            assert r_blocked.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value
            assert len(muse_transport.send_calls) == sends_before + 1
            reg.abandon_operation_local(r_timeout.local_request_id, reason="reconciled_in_test")

            # 7. Restart preserves lookup by local_request_id
            reg.close()
            reg = Registry(db_path=env["reg_path"])
            creds = CredentialStore(store_dir=env["sec_path"])
            dots_reopened = DotsAdapter(reg, creds, http_transport_factory=lambda u: env["transports"].get(u))
            muse_reopened = MuseAdapter(reg, creds, transport_factory=lambda _a: muse_transport)

            post_restart_dot = await dots_reopened.get_result(doobie_ag, r_doobie.local_request_id)
            assert post_restart_dot.status == OperationStatus.RESPONSE_RECEIVED.value
            assert post_restart_dot.reply == "DOT-REPLY[doobie]: nonce-doobie-1"

            post_restart_muse = await muse_reopened.get_result(muse_ag, r_muse.local_request_id)
            assert post_restart_muse.status == OperationStatus.RESPONSE_RECEIVED.value
            assert post_restart_muse.reply == "MUSE-REPLY[vm-muse-pilot-01]: nonce-muse-1"

            # 8. Disabling one binding blocks further dispatch on it while leaving the others working
            disabled_acc = reg.disable_account(rev_acc, reason="maintenance_test")
            assert disabled_acc is not None
            assert disabled_acc.verification_status == VerificationState.DISABLED.value

            rev_after = await dots_reopened.send(SendRequest(agent_id=rev_ag, content="should-be-blocked"))
            assert rev_after.accepted is False
            assert rev_after.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value

            doobie_after = await dots_reopened.send(
                SendRequest(agent_id=doobie_ag, content="still-works", wait=True, timeout_s=10)
            )
            assert doobie_after.status == OperationStatus.RESPONSE_RECEIVED.value
            assert doobie_after.reply == "DOT-REPLY[doobie]: still-works"

            muse_after = await muse_reopened.send(
                SendRequest(
                    agent_id=muse_ag,
                    content="still-works-muse",
                    correlation_id="still-works-muse",
                    wait=True,
                    timeout_s=10,
                )
            )
            assert muse_after.status == OperationStatus.RESPONSE_RECEIVED.value
            assert muse_after.reply == "MUSE-REPLY[vm-muse-pilot-01]: still-works-muse"
        finally:
            for b in bridges.values():
                await b.close()
            reg.close()

    asyncio.run(main())


def test_http_scoped_tokens_and_cli_entry_points(tmp_path, monkeypatch):
    """Tests real FastAPI HTTP API (operator vs scoped dispatch tokens, disablement)
    and real CLI commands (accounts, agents, doctor stages without sending messages,
    disable, tokens create/list/revoke).
    """

    async def setup():
        return await _setup_two_dots_and_muse(tmp_path, monkeypatch)

    env = asyncio.run(setup())
    reg: Registry = env["reg"]
    creds: CredentialStore = env["creds"]
    bridges: dict[str, DotsBridge] = env["bridges"]
    doobie_acc, doobie_ag = env["enrolled"]["doobie"]
    rev_acc, rev_ag = env["enrolled"]["dot-reviewer"]
    muse_acc, muse_ag = env["enrolled"]["muse"]

    # Wire service module to the isolated test registry/adapters and set operator token
    monkeypatch.setenv("STRATOSPHERE_API_TOKEN", "operator-super-secret-token")
    monkeypatch.setattr(svc_mod, "REGISTRY", reg)
    monkeypatch.setattr(svc_mod, "CREDS", creds)
    monkeypatch.setattr(
        svc_mod,
        "ADAPTERS",
        {
            "openai-dots": env["dots_adapter"],
            "meta-muse": env["muse_adapter"],
        },
    )

    try:
        client = TestClient(svc_mod.app)
        op_headers = {"Authorization": "Bearer operator-super-secret-token"}

        # Operator creates a narrowly scoped token for doobie + muse ONLY (NOT dot-reviewer)
        tok_resp = client.post(
            "/v1/tokens",
            headers=op_headers,
            json={
                "label": "pilot-scoped",
                "allowed_agent_ids": [doobie_ag, muse_ag],
                "scopes": ["dispatch", "read_result", "read_health"],
            },
        )
        assert tok_resp.status_code == 200
        tok_data = tok_resp.json()
        scoped_raw = tok_data["token"]
        token_id = tok_data["token_id"]
        assert scoped_raw.startswith("st_tok_")
        scoped_headers = {"Authorization": f"Bearer {scoped_raw}"}

        # Scoped token CANNOT access operator-only admin routes
        assert client.get("/v1/accounts", headers=scoped_headers).status_code == 403
        assert client.post(
            "/v1/accounts/enroll",
            headers=scoped_headers,
            json={"provider": "openai-dots", "alias": "x", "credentials": {}},
        ).status_code == 403
        assert client.post(f"/v1/accounts/{doobie_acc}/disable", headers=scoped_headers).status_code == 403
        assert client.delete(f"/v1/accounts/{doobie_acc}", headers=scoped_headers).status_code == 403
        assert client.get("/v1/tokens", headers=scoped_headers).status_code == 403
        assert client.get("/v1/diagnostics", headers=scoped_headers).status_code == 403

        # Scoped token sees ONLY its allowed agents
        ag_list = client.get("/v1/agents", headers=scoped_headers)
        assert ag_list.status_code == 200
        visible_ids = {a["agent_id"] for a in ag_list.json()["agents"]}
        assert visible_ids == {doobie_ag, muse_ag}

        # Scoped token DENIED on unauthorized agent (dot-reviewer) BEFORE contacting bridge
        rev_delivered_before = len(env["delivered"]["dot-reviewer"])
        denied_send = client.post(
            f"/v1/agents/{rev_ag}/messages",
            headers=scoped_headers,
            json={"content": "unauthorized"},
        )
        assert denied_send.status_code == 403
        assert len(env["delivered"]["dot-reviewer"]) == rev_delivered_before

        # Scoped token CAN dispatch and retrieve correlated result for allowed agent (doobie)
        ok_send = client.post(
            f"/v1/agents/{doobie_ag}/messages",
            headers=scoped_headers,
            json={"content": "via-scoped-token", "wait": False},
        )
        assert ok_send.status_code == 200
        receipt = ok_send.json()
        assert receipt["accepted"] is True
        assert receipt["status"] == OperationStatus.QUEUED_BY_BRIDGE.value
        assert receipt["bridge_request_id"]

        # Deliver correlated reply via upstream bridge and retrieve via scoped token
        asyncio.run(
            bridges["doobie"].reply_to_app(
                receipt["bridge_request_id"], "DOT-REPLY[doobie]: via-scoped-token"
            )
        )
        ok_res = client.get(
            f"/v1/agents/{doobie_ag}/results/{receipt['local_request_id']}",
            headers=scoped_headers,
        )
        assert ok_res.status_code == 200
        assert ok_res.json()["status"] == OperationStatus.RESPONSE_RECEIVED.value
        assert ok_res.json()["reply"] == "DOT-REPLY[doobie]: via-scoped-token"

        # Operator disables dot-reviewer via HTTP API; doobie & muse still work
        dis_resp = client.post(
            f"/v1/accounts/{rev_acc}/disable",
            headers=op_headers,
            json={"reason": "operator_pause"},
        )
        assert dis_resp.status_code == 200
        assert dis_resp.json()["account"]["verification_status"] == VerificationState.DISABLED.value

        # Revoking scoped token immediately yields 401
        rev_tok = client.delete(f"/v1/tokens/{token_id}", headers=op_headers)
        assert rev_tok.status_code == 200
        assert client.get("/v1/agents", headers=scoped_headers).status_code == 401

        # CLI entry points: wire _get_store and _adapters to isolated test state
        monkeypatch.setattr(cli_mod, "_get_store", lambda: (Registry(db_path=env["reg_path"]), creds))
        monkeypatch.setattr(
            cli_mod,
            "_adapters",
            lambda r, c: {
                "openai-dots": DotsAdapter(r, c, http_transport_factory=lambda u: env["transports"].get(u)),
                "meta-muse": MuseAdapter(r, c, transport_factory=lambda _a: env["muse_transport"]),
            },
        )
        runner = CliRunner()

        # Verify doctor distinguishes installed, configured, reachable, verified WITHOUT sending messages
        doobie_delivered_before = len(env["delivered"]["doobie"])
        muse_sends_before = len(env["muse_transport"].send_calls)

        doc_res = runner.invoke(cli_mod.app, ["doctor", "--json"])
        assert doc_res.exit_code == 0, doc_res.output
        doc_payload = json.loads(doc_res.output)
        assert len(env["delivered"]["doobie"]) == doobie_delivered_before
        assert len(env["muse_transport"].send_calls) == muse_sends_before

        by_alias = {b["alias"]: b for b in doc_payload["bindings"]}
        assert by_alias["doobie"]["stages"]["configured"] is True
        assert by_alias["doobie"]["stages"]["reachable"] is True
        assert by_alias["doobie"]["stages"]["verified"] is True
        assert by_alias["muse-proposer"]["stages"]["configured"] is True
        assert by_alias["muse-proposer"]["stages"]["reachable"] is True
        assert by_alias["muse-proposer"]["stages"]["verified"] is True
        # dot-reviewer was disabled above -> configured=False, verified=False
        assert by_alias["dot-reviewer"]["stages"]["configured"] is False
        assert by_alias["dot-reviewer"]["stages"]["verified"] is False

        # CLI tokens create / list / revoke
        t_create = runner.invoke(
            cli_mod.app,
            ["tokens", "create", "cli-pilot", "--agent", doobie_ag, "--json"],
        )
        assert t_create.exit_code == 0, t_create.output
        created_tok = json.loads(t_create.output)
        assert created_tok["token"].startswith("st_tok_")

        t_list = runner.invoke(cli_mod.app, ["tokens", "list", "--json"])
        assert t_list.exit_code == 0
        assert any(t["token_id"] == created_tok["token_id"] for t in json.loads(t_list.output))

        t_rev = runner.invoke(cli_mod.app, ["tokens", "revoke", created_tok["token_id"], "--json"])
        assert t_rev.exit_code == 0
        assert json.loads(t_rev.output)["revoked"] is True

        # CLI disable on doobie leaves muse-proposer intact
        d_cli = runner.invoke(cli_mod.app, ["disable", "doobie", "--reason", "cli_test", "--json"])
        assert d_cli.exit_code == 0, d_cli.output
        assert json.loads(d_cli.output)["verification_status"] == "disabled"
    finally:
        async def cleanup():
            for b in bridges.values():
                await b.close()

        asyncio.run(cleanup())
        reg.close()
