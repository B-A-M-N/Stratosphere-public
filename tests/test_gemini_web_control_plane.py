"""End-to-end control-plane integration tests for Gemini Apps Web across HTTP, MCP, CLI, and client.py."""

from __future__ import annotations

import asyncio
import json

import httpx
from starlette.testclient import TestClient
from typer.testing import CliRunner

from stratosphere.adapters.gemini_apps_web import GeminiAppsWebAdapter
from stratosphere.cli.main import app as cli_app
from stratosphere.client import StratosphereClient
from stratosphere.credentials import CredentialStore
from stratosphere.gemini_web.driver import Observation
from stratosphere.models import NativeOperationRequest, OperationStatus, Provider
from stratosphere.registry import Registry
from tests.test_gemini_apps_web import _FakeTaskDriver


def test_gemini_web_full_control_plane_http_mcp_cli_client_and_dedup(tmp_path, monkeypatch):
    import stratosphere.cli.main as cli_mod
    import stratosphere.mcp.server as mcp_srv
    import stratosphere.service as svc

    db_path = tmp_path / "cp.db"
    sec_dir = tmp_path / "cp_sec"
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))
    monkeypatch.setenv("STRATOSPHERE_API_TOKEN", "cp-token-xyz")

    drv = _FakeTaskDriver()
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    web_ad = GeminiAppsWebAdapter(
        reg,
        creds,
        driver_factory=lambda _c: drv,
        profiles_base_dir=tmp_path / "profiles",
    )

    monkeypatch.setattr(svc, "REGISTRY", reg)
    monkeypatch.setattr(svc, "CREDS", creds)
    all_adapters = svc.adapters(reg, creds)
    all_adapters["gemini-apps-web"] = web_ad
    monkeypatch.setattr(svc, "ADAPTERS", all_adapters)

    monkeypatch.setattr(mcp_srv, "REGISTRY", reg)
    monkeypatch.setattr(mcp_srv, "CREDS", creds)
    monkeypatch.setattr(mcp_srv, "_adapters", lambda *_a, **_kw: all_adapters)
    monkeypatch.setattr(cli_mod, "_adapters", lambda *_a, **_kw: all_adapters)

    http = TestClient(svc.app)
    headers = {"Authorization": "Bearer cp-token-xyz"}

    # 1. Enroll via HTTP
    enr = http.post(
        "/v1/accounts/enroll",
        headers=headers,
        json={
            "provider": "gemini-apps-web",
            "alias": "gweb-cp",
            "credentials": {
                "profile_ref": "gweb-cp",
                "opt_in_enabled": True,
                "expected_account_label": "owner@example.com",
            },
        },
    )
    assert enr.status_code == 200 and enr.json()["success"] is True
    acct_id = enr.json()["account_id"]
    ag_id = http.get(f"/v1/agents?account_id={acct_id}", headers=headers).json()["agents"][0]["agent_id"]

    # 2. Spawn via HTTP
    sp = http.post(
        f"/v1/agents/{ag_id}/messages",
        headers=headers,
        json={"channel": "spawn", "content": "Calculate 6 * 7", "idempotency_key": "job-47-run-1"},
    )
    assert sp.status_code == 200
    sp_data = sp.json()
    assert sp_data["accepted"] is True
    assert sp_data["status"] == OperationStatus.DELIVERY_OBSERVED.value
    worker_id = sp_data["conversation_id"]
    run1_id = sp_data["local_request_id"]
    assert len(drv.spawn_calls) == 1

    # 3. Duplicate key via MCP MUST return stored receipt with ZERO additional UI submits!
    mcp_dup = json.loads(
        mcp_srv.send_message(
            ag_id,
            "Calculate 6 * 7",
            channel="spawn",
            idempotency_key="job-47-run-1",
        )
    )
    assert mcp_dup["local_request_id"] == run1_id
    assert len(drv.spawn_calls) == 1

    # 4. Observe via MCP & inspect_sessions (must NOT expose restricted_thread_locator!)
    mcp_res = json.loads(mcp_srv.get_result(ag_id, run1_id))
    assert mcp_res["status"] == OperationStatus.DELIVERY_OBSERVED.value
    mcp_sess = json.loads(mcp_srv.inspect_sessions(ag_id, worker_id))
    assert mcp_sess["session"]["conversation_id"] == worker_id
    assert "restricted_thread_locator" not in mcp_sess["session"]
    assert "gemini.google.com" not in json.dumps(mcp_sess)

    # 5. Steer via CLI (--channel steer --target-local-request-id)
    runner = CliRunner()
    res_steer = runner.invoke(
        cli_app,
        [
            "send",
            ag_id,
            "Return only the number",
            "--channel",
            "steer",
            "--conversation",
            worker_id,
            "--target-local-request-id",
            run1_id,
            "--idempotency-key",
            "job-47-steer-1",
            "--json",
        ],
    )
    assert res_steer.exit_code == 0, res_steer.output
    steer_data = json.loads(res_steer.output)
    assert steer_data["local_request_id"] == run1_id
    assert steer_data["remote_metadata"]["steer_applied"] is True
    assert steer_data["remote_metadata"]["command_id"]

    # 6. Complete run 1, retrieve via StratosphereClient (client.py), then continue run 2
    drv.next_observe = Observation(
        thread_ref="https://gemini.google.com/app/task-1",
        phase="completed",
        turn_ref="turn-1",
        answer="42",
        terminal_evidence="status:ready|turn:turn-1",
    )

    # Wire StratosphereClient directly to FastAPI app via TestClient
    def _bridge_handler(req: httpx.Request) -> httpx.Response:
        resp = http.request(
            req.method,
            str(req.url.raw_path.decode("ascii")),
            headers=dict(req.headers),
            content=req.content,
        )
        return httpx.Response(resp.status_code, headers=dict(resp.headers), content=resp.content)

    sdk = StratosphereClient(base_url="http://testserver", token="cp-token-xyz", transport=httpx.MockTransport(_bridge_handler))
    r1_final = sdk.result(ag_id, run1_id)
    assert r1_final["status"] == OperationStatus.RESPONSE_RECEIVED.value
    assert r1_final["reply"] == "42"

    # Continue run 2 via client.py
    drv.next_instruct = Observation(
        thread_ref="https://gemini.google.com/app/task-1",
        phase="running",
        turn_ref="turn-2",
    )
    cont = sdk.send(
        ag_id,
        "Add 11 to your previous answer",
        channel="continue",
        conversation_id=worker_id,
        target_local_request_id=run1_id,
        idempotency_key="job-47-run-2",
    )
    assert cont["accepted"] is True
    run2_id = cont["local_request_id"]
    assert run2_id != run1_id

    # Cancel run 2 via client.py.cancel()
    cancelled = sdk.cancel(ag_id, run2_id)
    assert cancelled["status"] == OperationStatus.CANCELLED.value
    assert cancelled["remote_status"] == "stopped"

    # Release local worker and verify run 1 result remains queryable
    rel = asyncio.run(
        web_ad.invoke_native(NativeOperationRequest(agent_id=ag_id, operation="release_worker", params={"conversation_id": worker_id}))
    )
    assert rel.success is True
    assert sdk.result(ag_id, run1_id)["reply"] == "42"
    reg.close()
