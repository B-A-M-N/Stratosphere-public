"""End-to-end unit and integration tests for Google GenAI Interactions / Antigravity adapter.

Exercises real Stratosphere Registry, CredentialStore, Adapter, FastAPI Service,
MCP Server, CLI, and onboarding together using a dependency-injected mock Google GenAI SDK
client (zero live Google requests).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import json
from typing import Any, Optional

import pytest
from starlette.testclient import TestClient
from typer.testing import CliRunner

from stratosphere.adapters.google_genai_interactions import (
    DEFAULT_MANAGED_AGENT,
    GoogleGenAIInteractionsAdapter,
    GoogleGenAISDKUnavailableError,
)
from stratosphere.cli.main import app as cli_app
from stratosphere.credentials import CredentialStore
from stratosphere.models import (
    AuthRequest,
    ConversationRequest,
    NativeOperationRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VerificationState,
)
from stratosphere.registry import Registry


@dataclass
class _FakeInteraction:
    id: str
    environment_id: str
    status: str = "in_progress"
    output_text: Optional[str] = None
    error: Optional[str] = None
    model: str = "gemini-4-hydrogen"


class _FakeInteractionsAPI:
    def __init__(self, *, support_cancel: bool = True):
        self.create_calls: list[dict[str, Any]] = []
        self.get_calls: list[str] = []
        self.cancel_calls: list[str] = []
        self.records: dict[str, _FakeInteraction] = {}
        self.poll_transitions: dict[str, list[_FakeInteraction]] = {}
        self.next_create_exc: Optional[Exception] = None
        self.next_create_status: str = "in_progress"
        self.counter = 0
        self.env_counter = 0
        if not support_cancel:
            self.cancel = None  # type: ignore[assignment]

    def create(self, **kwargs) -> _FakeInteraction:
        self.create_calls.append(dict(kwargs))
        if self.next_create_exc is not None:
            exc = self.next_create_exc
            self.next_create_exc = None
            raise exc
        self.counter += 1
        iid = f"inter-{self.counter}"
        env = kwargs.get("environment")
        if not env or env == "remote":
            self.env_counter += 1
            env_id = f"env-{self.env_counter}"
        else:
            env_id = str(env)
        st = self.next_create_status
        out = f"reply:{kwargs.get('input')} (prev={kwargs.get('previous_interaction_id')}, env={env_id})" if st == "completed" else None
        rec = _FakeInteraction(id=iid, environment_id=env_id, status=st, output_text=out)
        self.records[iid] = rec
        return rec

    def get(self, *, id: str) -> _FakeInteraction:
        self.get_calls.append(id)
        q = self.poll_transitions.get(id)
        if q:
            nxt = q.pop(0)
            self.records[id] = nxt
            return nxt
        return self.records[id]

    def cancel(self, *, id: str) -> _FakeInteraction:
        self.cancel_calls.append(id)
        rec = self.records[id]
        rec.status = "cancelled"
        return rec


class _FakeAgentsAPI:
    def __init__(self):
        self.created: list[dict[str, Any]] = []

    def create(self, **kwargs):
        self.created.append(dict(kwargs))
        return {"id": kwargs["id"]}


class _FakeGenAIClient:
    def __init__(self, *, support_cancel: bool = True):
        self.interactions = _FakeInteractionsAPI(support_cancel=support_cancel)
        self.agents = _FakeAgentsAPI()


# ---------------------------------------------------------------------------
# A. Adapter lifecycle, stateful continuation, background polling, errors, restart
# ---------------------------------------------------------------------------


def test_genai_interactions_lifecycle_continuation_and_restart_recovery(tmp_path):
    db_path = tmp_path / "genai.db"
    sec_dir = tmp_path / "sec"
    fake_client = _FakeGenAIClient()

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    ad = GoogleGenAIInteractionsAdapter(reg, creds, client_factory=lambda _c: fake_client)

    # 1. Enroll account (api_key encrypted in CredentialStore, not marked live-qualified)
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                alias="antigravity-main",
                credentials={"api_key": "AIza-fake-secret-key-123"},
            )
        )
    )
    assert auth.success is True
    assert auth.verified is False
    assert auth.identity is not None
    assert auth.identity.verification_status == VerificationState.CONFIGURED.value
    agents = asyncio.run(ad.discover_agents(auth.account_id))
    assert len(agents) == 1
    assert agents[0].native_agent_id == DEFAULT_MANAGED_AGENT
    ag_id = agents[0].agent_id

    # Health distinguishes configured/sdk_ready vs verified_live
    h = asyncio.run(ad.health(ag_id))
    assert h.connected is False
    assert h.details["configured"] is True
    assert h.details["sdk_client_ready"] is True
    assert h.details["verified_live"] is False

    # 2. Turn 1: background execution provisions remote environment
    fake_client.interactions.next_create_status = "in_progress"
    r1 = asyncio.run(ad.send(SendRequest(agent_id=ag_id, content="generate fibonacci", idempotency_key="turn-1")))
    assert r1.accepted is True
    assert r1.provider_acknowledged is True
    assert r1.status == OperationStatus.DELIVERY_OBSERVED.value
    assert r1.remote_interaction_id == "inter-1"
    assert r1.remote_environment_id == "env-1"
    assert r1.conversation_id is not None
    assert fake_client.interactions.create_calls[-1]["environment"] == "remote"
    assert "previous_interaction_id" not in fake_client.interactions.create_calls[-1]

    # Session must NOT advance last_completed_interaction_id while still running!
    sess_mid = reg.get_interaction_session(r1.conversation_id)
    assert sess_mid is not None
    assert sess_mid["environment_id"] == "env-1"
    assert sess_mid["last_completed_interaction_id"] is None

    # Idempotency replay returns existing op without creating a duplicate remote interaction
    r1_dup = asyncio.run(ad.send(SendRequest(agent_id=ag_id, content="generate fibonacci", idempotency_key="turn-1")))
    assert r1_dup.local_request_id == r1.local_request_id
    assert len(fake_client.interactions.create_calls) == 1

    # Unresolved operation blocks concurrent turn on same conversation
    blocked = asyncio.run(ad.send(SendRequest(agent_id=ag_id, conversation_id=r1.conversation_id, content="too early")))
    assert blocked.accepted is False
    assert blocked.error_code == "unresolved_operation_in_flight"

    # 3. Poll Turn 1 to completion -> advances last_completed_interaction_id!
    fake_client.interactions.poll_transitions["inter-1"] = [
        _FakeInteraction(id="inter-1", environment_id="env-1", status="in_progress"),
        _FakeInteraction(id="inter-1", environment_id="env-1", status="completed", output_text="wrote fibonacci.txt"),
    ]
    w1 = asyncio.run(ad.wait_result(ag_id, r1.local_request_id, timeout_s=5, poll_interval_s=0.05))
    assert w1.status == OperationStatus.RESPONSE_RECEIVED.value
    assert w1.reply == "wrote fibonacci.txt"

    sess_done = reg.get_interaction_session(r1.conversation_id)
    assert sess_done is not None
    assert sess_done["last_completed_interaction_id"] == "inter-1"
    assert sess_done["environment_id"] == "env-1"

    reg.close()

    # 4. Restart recovery: reopen Registry + CredentialStore and continue Turn 2!
    reg2 = Registry(db_path=db_path)
    creds2 = CredentialStore(store_dir=sec_dir)
    ad2 = GoogleGenAIInteractionsAdapter(reg2, creds2, client_factory=lambda _c: fake_client)

    fake_client.interactions.next_create_status = "completed"
    r2 = asyncio.run(ad2.send(SendRequest(agent_id=ag_id, conversation_id=r1.conversation_id, content="plot chart.png", wait=True)))
    assert r2.status == OperationStatus.RESPONSE_RECEIVED.value
    assert r2.remote_interaction_id == "inter-2"
    assert r2.remote_environment_id == "env-1"
    assert r2.previous_interaction_id == "inter-1"
    assert fake_client.interactions.create_calls[-1]["environment"] == "env-1"
    assert fake_client.interactions.create_calls[-1]["previous_interaction_id"] == "inter-1"

    # 5. Failed turn must NOT corrupt last_completed_interaction_id
    fake_client.interactions.next_create_status = "failed"
    r_fail = asyncio.run(ad2.send(SendRequest(agent_id=ag_id, conversation_id=r1.conversation_id, content="bad task")))
    assert r_fail.status == OperationStatus.DEFINITIVELY_FAILED.value
    assert r_fail.error_code == "background_execution_failed"
    assert reg2.get_interaction_session(r1.conversation_id)["last_completed_interaction_id"] == "inter-2"

    # 6. Ambiguous network timeout records INDETERMINATE_DELIVERY and NEVER retries!
    calls_before = len(fake_client.interactions.create_calls)
    fake_client.interactions.next_create_exc = TimeoutError("network reset during create")
    r_indet = asyncio.run(ad2.send(SendRequest(agent_id=ag_id, conversation_id=r1.conversation_id, content="ambiguous")))
    assert r_indet.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert r_indet.error_code == "indeterminate_execution_state"
    assert len(fake_client.interactions.create_calls) == calls_before + 1
    assert reg2.get_interaction_session(r1.conversation_id)["last_completed_interaction_id"] == "inter-2"

    # 7. Decoupled reset_context keeps environment_id; reset_environment clears environment_id
    res_ctx = asyncio.run(
        ad2.invoke_native(NativeOperationRequest(agent_id=ag_id, operation="reset_context", params={"conversation_id": r1.conversation_id}))
    )
    assert res_ctx.success is True
    assert res_ctx.data["last_completed_interaction_id"] is None
    assert res_ctx.data["environment_id"] == "env-1"

    res_env = asyncio.run(
        ad2.invoke_native(NativeOperationRequest(agent_id=ag_id, operation="reset_environment", params={"conversation_id": r1.conversation_id}))
    )
    assert res_env.success is True
    assert res_env.data["environment_id"] is None

    # 8. Custom saved agent creation rejects reserved prefixes and registers valid IDs
    bad_ag = asyncio.run(
        ad2.invoke_native(NativeOperationRequest(agent_id=ag_id, operation="create_agent", params={"id": "google-forbidden"}))
    )
    assert bad_ag.success is False
    ok_ag = asyncio.run(
        ad2.invoke_native(
            NativeOperationRequest(
                agent_id=ag_id,
                operation="create_agent",
                params={"id": "my-custom-agent", "system_instruction": "Focused automation agent."},
            )
        )
    )
    assert ok_ag.success is True
    assert ok_ag.data["google_agent_id"] == "my-custom-agent"
    reg2.close()


def test_genai_interactions_cancellation_error_classification_and_isolation(tmp_path):
    reg = Registry(db_path=tmp_path / "iso.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    fake_client = _FakeGenAIClient(support_cancel=True)
    ad = GoogleGenAIInteractionsAdapter(reg, creds, client_factory=lambda _c: fake_client)

    a1 = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GOOGLE_GENAI_INTERACTIONS, alias="acct-1", credentials={"api_key": "k1"})))
    a2 = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GOOGLE_GENAI_INTERACTIONS, alias="acct-2", credentials={"api_key": "k2"})))
    ag1 = asyncio.run(ad.discover_agents(a1.account_id))[0].agent_id
    ag2 = asyncio.run(ad.discover_agents(a2.account_id))[0].agent_id

    # Start background task on acct-1
    fake_client.interactions.next_create_status = "in_progress"
    r1 = asyncio.run(ad.send(SendRequest(agent_id=ag1, content="long running task")))
    assert r1.status == OperationStatus.DELIVERY_OBSERVED.value

    # Cross-account get_result, cancel, and conversation continuation MUST fail closed!
    with pytest.raises(PermissionError):
        asyncio.run(ad.get_result(ag2, r1.local_request_id))
    with pytest.raises(PermissionError):
        asyncio.run(ad.cancel_operation(ag2, r1.local_request_id))
    cross_send = asyncio.run(ad.send(SendRequest(agent_id=ag2, conversation_id=r1.conversation_id, content="hijack")))
    assert cross_send.accepted is False
    assert cross_send.error_code == "conversation_ownership_mismatch"

    # Authorized cancel transitions to CANCELLED (distinct from definitively_failed) without advancing session
    cancelled = asyncio.run(ad.cancel_operation(ag1, r1.local_request_id))
    assert cancelled.status == OperationStatus.CANCELLED.value
    assert cancelled.remote_status == "cancelled"
    assert fake_client.interactions.cancel_calls == ["inter-1"]
    assert reg.get_interaction_session(r1.conversation_id)["last_completed_interaction_id"] is None

    # SDK without cancel method must report cancellation_unsupported (never simulate cancellation!)
    no_cancel_client = _FakeGenAIClient(support_cancel=False)
    ad_nc = GoogleGenAIInteractionsAdapter(reg, creds, client_factory=lambda _c: no_cancel_client)
    no_cancel_client.interactions.next_create_status = "in_progress"
    r2 = asyncio.run(ad_nc.send(SendRequest(agent_id=ag2, content="cannot cancel")))
    c2 = asyncio.run(ad_nc.cancel_operation(ag2, r2.local_request_id))
    assert c2.error_code == "cancellation_unsupported"
    assert c2.status == OperationStatus.DELIVERY_OBSERVED.value

    # Account deletion cascades google_interaction_sessions without affecting acct-2
    reg.delete_account(a1.account_id)
    assert reg.get_interaction_session(r1.conversation_id) is None
    assert reg.get_interaction_session(r2.conversation_id) is not None
    reg.close()


# ---------------------------------------------------------------------------
# B. Full HTTP API + MCP Server + CLI + `setup antigravity` Integration
# ---------------------------------------------------------------------------


def test_genai_interactions_http_mcp_and_cli_integration(tmp_path, monkeypatch):
    import stratosphere.service as svc
    import stratosphere.mcp.server as mcp_srv

    db_path = tmp_path / "full.db"
    sec_dir = tmp_path / "full_sec"
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))
    monkeypatch.setenv("STRATOSPHERE_API_TOKEN", "test-token-123")

    fake_client = _FakeGenAIClient(support_cancel=True)
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    genai_adapter = GoogleGenAIInteractionsAdapter(reg, creds, client_factory=lambda _c: fake_client)

    monkeypatch.setattr(svc, "REGISTRY", reg)
    monkeypatch.setattr(svc, "CREDS", creds)
    svc_adapters = svc.adapters(reg, creds)
    svc_adapters["google-genai-interactions"] = genai_adapter
    monkeypatch.setattr(svc, "ADAPTERS", svc_adapters)

    monkeypatch.setattr(mcp_srv, "REGISTRY", reg)
    monkeypatch.setattr(mcp_srv, "CREDS", creds)
    monkeypatch.setattr(mcp_srv, "_adapters", lambda *_a, **_kw: svc_adapters)

    http = TestClient(svc.app)
    headers = {"Authorization": "Bearer test-token-123"}

    # 1. HTTP Enroll (never returns credential_ref or api_key)
    enr = http.post(
        "/v1/accounts/enroll",
        headers=headers,
        json={
            "provider": "google-genai-interactions",
            "alias": "ag-http",
            "credentials": {"api_key": "AIza-super-secret"},
        },
    )
    assert enr.status_code == 200
    enr_data = enr.json()
    assert enr_data["success"] is True
    assert enr_data["identity"]["credential_ref"] is None
    assert "AIza-super-secret" not in json.dumps(enr_data)

    # 2. HTTP Discover agent & submit background interaction
    ags = http.get(f"/v1/agents?account_id={enr_data['account_id']}", headers=headers).json()["agents"]
    assert len(ags) == 1
    ag_id = ags[0]["agent_id"]

    fake_client.interactions.next_create_status = "in_progress"
    send_resp = http.post(f"/v1/agents/{ag_id}/messages", headers=headers, json={"content": "run task via http"})
    assert send_resp.status_code == 200
    send_data = send_resp.json()
    assert send_data["status"] == OperationStatus.DELIVERY_OBSERVED.value
    assert send_data["remote_interaction_id"] == "inter-1"
    assert send_data["remote_environment_id"] == "env-1"

    # 3. HTTP Inspect sessions (no credentials leaked)
    sess_resp = http.get(f"/v1/agents/{ag_id}/sessions", headers=headers)
    assert sess_resp.status_code == 200
    assert len(sess_resp.json()["sessions"]) == 1
    assert "AIza-super-secret" not in sess_resp.text

    # 4. HTTP Cancel background interaction
    cancel_resp = http.post(
        f"/v1/agents/{ag_id}/cancel",
        headers=headers,
        json={"local_request_id": send_data["local_request_id"]},
    )
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["status"] == OperationStatus.CANCELLED.value

    # 5. MCP Server tools: send_message, inspect_sessions, cancel_operation
    fake_client.interactions.next_create_status = "completed"
    mcp_send = json.loads(mcp_srv.send_message(ag_id, "run via mcp", conversation_id=send_data["conversation_id"], wait=True))
    assert mcp_send["status"] == OperationStatus.RESPONSE_RECEIVED.value
    mcp_sess = json.loads(mcp_srv.inspect_sessions(ag_id, send_data["conversation_id"]))
    assert mcp_sess["session"]["last_completed_interaction_id"] == "inter-2"
    assert "AIza-super-secret" not in json.dumps(mcp_sess)

    # 6. CLI `setup antigravity`, `sessions`, and `login`
    runner = CliRunner()
    monkeypatch.setenv("GEMINI_API_KEY", "AIza-cli-secret")
    monkeypatch.setattr("stratosphere.onboarding.typer.prompt", lambda _p, default="": default)
    res_setup = runner.invoke(cli_app, ["setup", "antigravity", "--alias", "ag-cli"])
    assert res_setup.exit_code == 0, res_setup.output

    res_sess = runner.invoke(cli_app, ["sessions", ag_id, "--json"])
    assert res_sess.exit_code == 0, res_sess.output
    assert len(json.loads(res_sess.output)["sessions"]) == 1
    assert "AIza-super-secret" not in res_sess.output
    reg.close()
