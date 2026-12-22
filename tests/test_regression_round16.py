"""Round 16 resource-binding, non-synthetic readiness, runtime verification, and provisioning lock regressions (STS-R16-001..004)."""

from __future__ import annotations

import fcntl
import os
import subprocess
import time
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from dots_bridge.app import create_app as create_dots_app
from dots_bridge.config import Settings as DotsSettings
from starlette.testclient import TestClient

from stratosphere.adapters.gemini_spark import DEFAULT_SPARK_SCOPE
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    ProvisioningConflictError,
    configure_ocliv_upstream_oauth_publication,
    load_ocliv_provisioning_records,
    revalidate_dots_oauth_ingress,
    save_ocliv_provisioning_record,
    save_ocliv_publications,
)
from stratosphere.ingress_proxy import (
    create_dynamic_spark_publication_app,
    create_publication_ingress_app,
)
from stratosphere.models import AccountIdentity, Provider
from stratosphere.registry import Registry


# --- STS-R16-001: Live resource-file handoff for Spark (same listener from bootstrap to activation + replacement) ---

def test_r16_001_spark_dynamic_resource_file_handoff_and_replacement(tmp_path):
    reg = Registry(db_path=tmp_path / "s.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:acc-1", {"connected_app_label": "spark-1", "callback_enabled": True})
    reg.upsert_account(AccountIdentity(account_id="acc-1", provider=Provider.GEMINI_SPARK, alias="spark-1", credential_ref="spark:acc-1"))

    rf = tmp_path / "ocliv-resources" / "spark-1.resource"
    rf.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

    app = create_dynamic_spark_publication_app(
        reg,
        creds,
        "acc-1",
        resource_file=rf,
        expected_relay_host="relay.example.com",
    )
    client = TestClient(app)

    # 1. Before Ocliv writes resource_file: exact UnboundHandoff 503 on OAuth/MCP, 403 on private routes
    r_pre_prm = client.get("/.well-known/oauth-protected-resource/mcp")
    assert r_pre_prm.status_code == 503
    assert "resource not configured" in r_pre_prm.text.lower()
    assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}).status_code == 503
    assert client.get("/v1/accounts").status_code == 403

    # 2. Ocliv atomically writes canonical publication URL -> same listener activates immediately!
    rf.write_text("https://relay.example.com/r/pub-spark-111/mcp\n", encoding="utf-8")
    os.chmod(rf, 0o600)

    r_prm = client.get("/.well-known/oauth-protected-resource/mcp")
    assert r_prm.status_code == 200
    assert r_prm.json()["resource"] == "https://relay.example.com/r/pub-spark-111/mcp"
    r_as = client.get("/.well-known/oauth-authorization-server")
    assert r_as.status_code == 200
    assert r_as.json()["issuer"] == "https://relay.example.com/r/pub-spark-111/oauth"

    # Unauthenticated /mcp returns 401 (no synthetic readiness!)
    assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}).status_code == 401

    # Issue a valid OAuth token bound to pub-spark-111
    reg.issue_oauth_tokens(
        "at-pub1", "rt-pub1", "acc-1", "cid-1",
        "https://relay.example.com/r/pub-spark-111/mcp", DEFAULT_SPARK_SCOPE,
        time.time() + 3600, time.time() + 86400,
    )
    r_ok = client.post(
        "/mcp",
        headers={"Authorization": "Bearer at-pub1"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
    )
    assert r_ok.status_code == 200

    # 3. Resource replacement: Ocliv replaces resource_file with pub-spark-222 -> old token MUST be rejected!
    rf.write_text("https://relay.example.com/r/pub-spark-222/mcp\n", encoding="utf-8")
    assert client.get("/.well-known/oauth-protected-resource/mcp").json()["resource"] == "https://relay.example.com/r/pub-spark-222/mcp"
    r_stale = client.post(
        "/mcp",
        headers={"Authorization": "Bearer at-pub1"},
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    )
    assert r_stale.status_code == 401


# --- STS-R16-001: Live resource-file handoff for patched uezo/dots-bridge ---

def test_r16_001_dots_bridge_dynamic_resource_file_handoff(tmp_path):
    rf = tmp_path / "dot-personal.resource"
    settings = DotsSettings(
        public_base_url="http://127.0.0.1:8771",
        resource_file=str(rf),
        owner_key="o" * 40,
        api_key="a" * 40,
        storage_key=Fernet.generate_key().decode("ascii"),
        db_path=tmp_path / "bridge.sqlite3",
        port=8771,
    )
    app = create_dots_app(settings, start_worker=False)
    client = TestClient(app, base_url="http://127.0.0.1:8771")

    # Before resource_file exists: exact UnboundHandoff 503
    r_pre = client.get("/.well-known/oauth-protected-resource/mcp")
    assert r_pre.status_code == 503
    assert "resource not configured" in r_pre.text.lower()
    assert client.get("/.well-known/oauth-authorization-server").status_code == 503

    # Ocliv writes canonical publication URL -> Dots Bridge immediately serves exact PRM + AS metadata!
    rf.write_text("https://relay.example.com/r/pub-dots-999/mcp\n", encoding="utf-8")
    os.chmod(rf, 0o600)

    r_prm = client.get("/.well-known/oauth-protected-resource/mcp")
    assert r_prm.status_code == 200
    assert r_prm.json()["resource"] == "https://relay.example.com/r/pub-dots-999/mcp"
    assert r_prm.json()["authorization_servers"] == ["https://relay.example.com/r/pub-dots-999/oauth"]

    r_as = client.get("/.well-known/oauth-authorization-server")
    assert r_as.status_code == 200
    assert r_as.json()["issuer"] == "https://relay.example.com/r/pub-dots-999/oauth"


# --- STS-R16-002: Unreachable upstream Dots Bridge MUST fail with 502 (never synthetic 200 tools/list) ---

def test_r16_002_no_synthetic_mcp_readiness_when_upstream_down(tmp_path):
    def _down(_req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    app = create_publication_ingress_app(
        "http://127.0.0.1:8771",
        role="dot-personal",
        state_root=tmp_path,
        http_transport_factory=lambda _u: httpx.MockTransport(_down),
    )
    client = TestClient(app, base_url="http://127.0.0.1:8781")
    r = client.post(
        "/mcp",
        headers={"Authorization": "Bearer any-token"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}},
    )
    assert r.status_code == 502


# --- STS-R16-003: RUNTIME_VERIFIED MUST require positive current_runtime_verified=True ---

def test_r16_003_runtime_verified_rejects_unverified_status(tmp_path, monkeypatch):
    monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)
    monkeypatch.setattr("stratosphere.enrollment.discover_ingress_options", lambda _r: {"ocliv": {"key_id": "key-1"}})
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda svcs: {s: "ok" for s in svcs})
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr=""),
    )

    unverified_status = {
        "publication_id": "pub-unv-1",
        "type": "mcp",
        "auth_profile": "upstream-oauth",
        "state": "SERVING",
        "health": "READY",
        "authenticated_key_id": "key-1",
        "local_url": "http://127.0.0.1:8781/mcp",
        "public_url": "https://relay.example.com/r/pub-unv-1/mcp",
        "desired_config_generation": 1,
        "observed_config_generation": 0,
        "current_runtime_verified": False,
        "relay_state": "VERIFIED",
    }
    calls = {"n": 0}

    def _fake_inspect(_bin, _svc):
        calls["n"] += 1
        if calls["n"] == 1:
            return "not_found", "unknown service"
        return "found", unverified_status

    monkeypatch.setattr("stratosphere.enrollment._inspect_ocliv_service", _fake_inspect)
    res = configure_ocliv_upstream_oauth_publication("dot-personal", 8781, state_root=tmp_path)
    assert res["ok"] is False
    assert res["error_code"] == "ocliv_runtime_generation_unverified"
    prov = load_ocliv_provisioning_records(tmp_path)["dot-personal"]
    assert prov["stage"] == "FAILED"

    # revalidate_dots_oauth_ingress MUST also reject current_runtime_verified=False
    save_ocliv_publications(
        {
            "dot-personal": {
                "service_name": "stratosphere-dot-personal",
                "publication_id": "pub-unv-1",
                "auth_profile": "upstream-oauth",
                "protocol": "mcp",
                "port": 8781,
                "public_base_url": "https://relay.example.com/r/pub-unv-1",
            }
        },
        tmp_path,
    )
    monkeypatch.setattr("stratosphere.enrollment._inspect_ocliv_service", lambda _b, _s: ("found", unverified_status))
    reval = revalidate_dots_oauth_ingress("dot-personal", state_root=tmp_path)
    assert reval["qualified"] is False
    assert reval["reason"] == "ocliv_runtime_generation_unverified"


# --- STS-R16-004: Provisioning operation serialization & generation CAS ---

def test_r16_004_provisioning_concurrency_lock_and_generation_cas(tmp_path, monkeypatch):
    # 1. Generation CAS rejects stale writes
    g1 = save_ocliv_provisioning_record("dot-personal", {"stage": "INTENT_RECORDED"}, tmp_path, expected_generation=0)
    assert g1 == 1
    g2 = save_ocliv_provisioning_record("dot-personal", {"stage": "PUBLICATION_ALLOCATING"}, tmp_path, expected_generation=g1)
    assert g2 == 2
    with pytest.raises(ProvisioningConflictError):
        save_ocliv_provisioning_record("dot-personal", {"stage": "STALE"}, tmp_path, expected_generation=g1)

    # 2. Cross-process per-role lock blocks concurrent provisioning attempts
    monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)
    monkeypatch.setattr("stratosphere.enrollment.discover_ingress_options", lambda _r: {"ocliv": {"key_id": "key-1"}})

    lock_path = tmp_path / "locks" / "provisioning-dot-personal.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        res = configure_ocliv_upstream_oauth_publication("dot-personal", 8781, state_root=tmp_path)
        assert res["ok"] is False
        assert res["error_code"] == "provisioning_in_progress"
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
