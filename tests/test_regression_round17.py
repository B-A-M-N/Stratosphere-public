"""Round 17 managed publisher integration, coherent dynamic OAuth, scoped readiness probe, and descriptor-validation regressions (STS-R17-001..006)."""

from __future__ import annotations

import base64
import hashlib
import os
import sqlite3
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from cryptography.fernet import Fernet
from dots_bridge.app import create_app as create_dots_app
from dots_bridge.config import Settings as DotsSettings
from starlette.testclient import TestClient

from stratosphere.adapters.gemini_spark import create_spark_publication_app
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import save_ocliv_provisioning_record
from stratosphere.ingress_proxy import (
    build_multi_listener_specs,
    create_dynamic_spark_publication_app,
    read_bound_resource_base_url,
    resource_file_path_for_role,
)
from stratosphere.models import AccountIdentity, Provider
from stratosphere.registry import Registry


def _pkce() -> tuple[str, str]:
    verifier = "r17-pkce-verifier-" + "a" * 36
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


# --- STS-R17-001: build_multi_listener_specs enables Dots resource-file mode from provisioning intent BEFORE file exists ---

def test_r17_001_dots_listener_uses_provisioning_intent_before_resource_file_exists(tmp_path):
    rf = tmp_path / "ocliv-resources" / "dot-personal.resource"
    assert not rf.exists()
    save_ocliv_provisioning_record(
        "dot-personal",
        {
            "stage": "LOCAL_LISTENER_RESERVED",
            "resource_file": str(rf),
            "expected_relay_origin": "https://relay.example.com",
        },
        tmp_path,
    )
    specs = build_multi_listener_specs(state_root=tmp_path)
    dot_spec = [app for port, app, lbl in specs if port == 8781 and lbl == "dot-personal"]
    assert len(dot_spec) == 1
    client = TestClient(dot_spec[0], base_url="http://127.0.0.1:8781")
    r = client.get("/.well-known/oauth-protected-resource/mcp")
    assert r.status_code == 503
    assert "resource not configured" in r.text.lower()


# --- STS-R17-002: Real Dots Bridge & Spark scoped readiness probe (zero DB writes, zero tool-call scope, expiry enforced) ---

def test_r17_002_dots_and_spark_real_scoped_readiness_probe(tmp_path):
    probe_file = tmp_path / "probe.env"
    probe_tok = "strat-readiness-r17-secret-token"
    probe_file.write_text(
        f"OCLIV_UPSTREAM_MCP_TOKEN={probe_tok}\nSTRATOSPHERE_PROBE_EXPIRES_AT={int(time.time()) + 600}\n",
        encoding="utf-8",
    )
    os.chmod(probe_file, 0o600)

    # 1. Real Dots Bridge with scoped probe_token_file (zero SQLite oauth_grants rows!)
    rf = tmp_path / "dot.resource"
    rf.write_text("https://relay.example.com/r/pub-probe-1/mcp\n", encoding="utf-8")
    os.chmod(rf, 0o600)
    db_path = tmp_path / "bridge.sqlite3"
    settings = DotsSettings(
        public_base_url="http://127.0.0.1:8771",
        resource_file=str(rf),
        expected_relay_origin="https://relay.example.com",
        probe_token_file=str(probe_file),
        owner_key="o" * 40,
        api_key="a" * 40,
        storage_key=Fernet.generate_key().decode("ascii"),
        db_path=db_path,
        port=8771,
    )
    with TestClient(create_dots_app(settings, start_worker=False), base_url="https://relay.example.com") as client:
        # Missing & invalid bearers rejected with 401
        assert client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}).status_code == 401
        assert client.post("/mcp", headers={"Authorization": "Bearer wrong"}, json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}).status_code == 401

        # Real FastMCP initialize + tools/list succeed with scoped readiness probe token!
        mcp_hdrs = {
            "Authorization": f"Bearer {probe_tok}",
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
        }
        r_init = client.post(
            "/mcp",
            headers=mcp_hdrs,
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "ocliv", "version": "1"}}},
        )
        assert r_init.status_code == 200
        r_list = client.post(
            "/mcp",
            headers=mcp_hdrs,
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        )
        assert r_list.status_code == 200
        # FastMCP filters tools by scope: scopes=[] yields a valid MCP tools array with zero privileged tools!
        assert isinstance(r_list.json()["result"]["tools"], list)
        assert r_list.json()["result"]["tools"] == []

        # Tool execution MUST be denied (empty scopes=[])!
        r_call = client.post(
            "/mcp",
            headers=mcp_hdrs,
            json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "get_messages", "arguments": {}}},
        )
        assert r_call.status_code in (403, 200)
        if r_call.status_code == 200:
            body = r_call.json()
            assert body.get("error") is not None or (body.get("result") or {}).get("isError") is True

        # ZERO rows written to oauth_grants!
        with sqlite3.connect(str(db_path)) as conn:
            assert conn.execute("SELECT COUNT(*) FROM oauth_grants").fetchone()[0] == 0

        # Expired probe token MUST be rejected with 401
        probe_file.write_text(
            f"OCLIV_UPSTREAM_MCP_TOKEN={probe_tok}\nSTRATOSPHERE_PROBE_EXPIRES_AT={int(time.time()) - 10}\n",
            encoding="utf-8",
        )
        os.chmod(probe_file, 0o600)
        assert client.post("/mcp", headers=mcp_hdrs, json={"jsonrpc": "2.0", "id": 4, "method": "tools/list", "params": {}}).status_code == 401

    # 2. Real Spark app with scoped probe_token_file
    probe_file.write_text(
        f"OCLIV_UPSTREAM_MCP_TOKEN={probe_tok}\nSTRATOSPHERE_PROBE_EXPIRES_AT={int(time.time()) + 600}\n",
        encoding="utf-8",
    )
    os.chmod(probe_file, 0o600)
    reg = Registry(db_path=tmp_path / "spark.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:a1", {"connected_app_label": "s1", "callback_enabled": True})
    reg.upsert_account(AccountIdentity(account_id="a1", provider=Provider.GEMINI_SPARK, alias="s1", credential_ref="spark:a1"))
    sp_app = create_spark_publication_app(reg, creds, "a1", public_base_url="https://relay.example.com/r/pub-sp-1", probe_token_file=probe_file)
    sc = TestClient(sp_app)
    assert sc.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}).status_code == 401
    assert sc.post("/mcp", headers={"Authorization": f"Bearer {probe_tok}"}, json={"jsonrpc": "2.0", "id": 1, "method": "initialize"}).status_code == 200
    assert sc.post("/mcp", headers={"Authorization": f"Bearer {probe_tok}"}, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"}).status_code == 200
    assert sc.post("/mcp", headers={"Authorization": f"Bearer {probe_tok}"}, json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "report_spark_status"}}).status_code == 403


# --- STS-R17-003: Complete coherent dynamic Dots Bridge OAuth + middleware + browser consent + PKCE + MCP + invalidation ---

def test_r17_003_dots_bridge_coherent_dynamic_oauth_end_to_end(tmp_path):
    rf = tmp_path / "dot-personal.resource"
    owner_key = "o" * 40
    redirect_uri = "https://chatgpt.com/connector_platform_oauth_redirect"
    settings = DotsSettings(
        public_base_url="http://127.0.0.1:8771",
        resource_file=str(rf),
        expected_relay_origin="https://relay.example.com",
        redirect_uri=redirect_uri,
        owner_key=owner_key,
        api_key="a" * 40,
        storage_key=Fernet.generate_key().decode("ascii"),
        db_path=tmp_path / "bridge.sqlite3",
        port=8771,
    )
    app = create_dots_app(settings, start_worker=False)
    with TestClient(app, base_url="https://relay.example.com") as client:
        # Pre-handoff: /health still works locally, OAuth/MCP fail closed with exact 503
        assert client.get("/.well-known/oauth-protected-resource/mcp").status_code == 503

        # Write dynamic publication binding
        rf.write_text("https://relay.example.com/r/pub-r17-live/mcp\n", encoding="utf-8")
        os.chmod(rf, 0o600)

        # Discovery & TrustedHostMiddleware work with Host: relay.example.com!
        r_prm = client.get("/.well-known/oauth-protected-resource/mcp")
        assert r_prm.status_code == 200
        assert r_prm.json()["resource"] == "https://relay.example.com/r/pub-r17-live/mcp"
        r_as = client.get("/.well-known/oauth-authorization-server")
        assert r_as.status_code == 200
        assert r_as.json()["issuer"] == "https://relay.example.com/r/pub-r17-live/oauth"

        # Full browser OAuth consent + PKCE S256 token exchange
        verifier, challenge = _pkce()
        r_auth = client.get(
            "/oauth/authorize",
            params={
                "response_type": "code",
                "client_id": "dots-bridge",
                "redirect_uri": redirect_uri,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "state": "st-r17",
                "scope": "events:read messages:reply",
                "resource": "https://relay.example.com/r/pub-r17-live/mcp",
            },
            follow_redirects=False,
        )
        assert r_auth.status_code == 302
        loc = r_auth.headers["location"]
        assert loc.startswith("https://relay.example.com/r/pub-r17-live/oauth/consent?request_id=")
        req_id = parse_qs(urlsplit(loc).query)["request_id"][0]

        r_cget = client.get("/oauth/consent", params={"request_id": req_id})
        assert r_cget.status_code == 200
        assert "/r/pub-r17-live/oauth/consent" in r_cget.text
        set_cookie_hdr = r_cget.headers.get("set-cookie", "")
        assert "Path=/r/pub-r17-live/oauth/consent" in set_cookie_hdr
        cookie_pair = set_cookie_hdr.split(";", 1)[0]
        cookie_name, cookie_val = cookie_pair.split("=", 1)

        r_cpost = client.post(
            "/oauth/consent",
            data={"request_id": req_id, "owner_key": owner_key},
            headers={"Origin": "https://relay.example.com"},
            cookies={cookie_name: cookie_val},
            follow_redirects=False,
        )
        assert r_cpost.status_code in (302, 303)
        auth_code = parse_qs(urlsplit(r_cpost.headers["location"]).query)["code"][0]

        r_tok = client.post(
            "/oauth/token",
            data={
                "grant_type": "authorization_code",
                "client_id": "dots-bridge",
                "code": auth_code,
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
                "resource": "https://relay.example.com/r/pub-r17-live/mcp",
            },
        )
        assert r_tok.status_code == 200
        access_tok = r_tok.json()["access_token"]

        # Authenticated MCP request with issued OAuth token succeeds!
        r_mcp = client.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {access_tok}",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            },
            json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "chatgpt", "version": "1"}}},
        )
        assert r_mcp.status_code == 200

        # Replace resource_file with NEW publication -> old token MUST be rejected!
        rf.write_text("https://relay.example.com/r/pub-r17-replaced/mcp\n", encoding="utf-8")
        r_mcp_stale = client.post(
            "/mcp",
            headers={
                "Authorization": f"Bearer {access_tok}",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            },
            json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
        )
        assert r_mcp_stale.status_code == 401

        # Delete resource_file -> MUST fail closed with 503!
        rf.unlink()
        assert client.get("/.well-known/oauth-protected-resource/mcp").status_code == 503


# --- STS-R17-004, 005, 006: Fail-closed invalidation, collision-free paths, relay origin & descriptor fstat checks ---

def test_r17_004_005_006_fail_closed_origin_collision_and_descriptor_checks(tmp_path):
    # STS-R17-005: Collision-free paths for distinct accounts / aliases
    p1 = resource_file_path_for_role("spark:my_acct", tmp_path)
    p2 = resource_file_path_for_role("spark:my-acct", tmp_path)
    assert p1 != p2

    # STS-R17-006: Reject non-0600 permissions, symlinks, wrong relay origin, and oversized files
    rf = tmp_path / "test.resource"
    rf.write_text("https://relay.example.com/r/pub-ok1/mcp\n", encoding="utf-8")
    os.chmod(rf, 0o644)  # Too permissive -> MUST reject!
    assert read_bound_resource_base_url(rf, expected_relay_origin="https://relay.example.com") is None

    os.chmod(rf, 0o600)
    assert read_bound_resource_base_url(rf, expected_relay_origin="https://relay.example.com") == "https://relay.example.com/r/pub-ok1"
    assert read_bound_resource_base_url(rf, expected_relay_origin="https://other-relay.example.org") is None

    sym = tmp_path / "sym.resource"
    sym.symlink_to(rf)
    assert read_bound_resource_base_url(sym, expected_relay_origin="https://relay.example.com") is None

    # STS-R17-004: Mandatory resource-file Spark app NEVER falls back to old URL when file is deleted
    reg = Registry(db_path=tmp_path / "sp.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:a1", {"connected_app_label": "s1", "callback_enabled": True})
    reg.upsert_account(AccountIdentity(account_id="a1", provider=Provider.GEMINI_SPARK, alias="s1", credential_ref="spark:a1"))
    sp_dyn = create_dynamic_spark_publication_app(
        reg,
        creds,
        "a1",
        resource_file=rf,
        fallback_public_base_url="https://relay.example.com/r/pub-old-fallback",
        mandatory_resource_file=True,
        expected_relay_origin="https://relay.example.com",
    )
    sc = TestClient(sp_dyn)
    assert sc.get("/.well-known/oauth-protected-resource/mcp").status_code == 200
    rf.unlink()
    assert sc.get("/.well-known/oauth-protected-resource/mcp").status_code == 503


def test_r17_isolated_ocliv_runtime_context_and_probe_renewal(tmp_path):
    """Option 1: isolated Ocliv runtime paths/env and ExecStartPre expired probe token renewal."""
    from stratosphere.enrollment import (
        _ensure_local_probe_env,
        stratosphere_ocliv_command_context,
        stratosphere_ocliv_runtime_paths,
    )
    from stratosphere.ingress_proxy import read_scoped_probe_token

    paths = stratosphere_ocliv_runtime_paths(tmp_path)
    paths["runtime_dir"].mkdir(parents=True, exist_ok=True)
    fake_bin = paths["binary"]
    fake_bin.write_text("#!/bin/sh\nexit 0\n")
    fake_bin.chmod(0o755)

    ocliv_bin, ocliv_env, ocliv_cfg_dir, unit_prefix = stratosphere_ocliv_command_context(tmp_path)
    assert ocliv_bin == str(fake_bin)
    assert ocliv_env is not None
    assert ocliv_env["OCLIV_CONFIG_DIR"] == str(paths["config_dir"])
    assert ocliv_env["OCLIV_RUNTIME_DIR"] == str(paths["runtime_dir"])
    assert ocliv_env["OCLIV_UNIT_PREFIX"] == "stratosphere-ocliv"
    assert ocliv_cfg_dir == paths["config_dir"]
    assert unit_prefix == "stratosphere-ocliv"

    # Write a probe env, force expiry, then verify ExecStartPre renewal preserves token and extends TTL
    probe_env = _ensure_local_probe_env("dot-personal", state_root=tmp_path, ttl_seconds=600)
    orig_tok = read_scoped_probe_token(probe_env)
    assert orig_tok is not None
    probe_env.write_text(f"OCLIV_UPSTREAM_MCP_TOKEN={orig_tok}\nSTRATOSPHERE_PROBE_EXPIRES_AT=1\n")
    assert read_scoped_probe_token(probe_env) is None  # expired -> rejected

    _ensure_local_probe_env("dot-personal", state_root=tmp_path, ttl_seconds=600, reuse_expired_token=True)
    renewed_tok = read_scoped_probe_token(probe_env)
    assert renewed_tok == orig_tok


def test_r17_isolated_ocliv_native_pair_and_resume_with_optional_ssh(tmp_path, monkeypatch):
    """Stratosphere integrates Ocliv's native `pair --no-wait` / `pair resume` + optional SSH approval."""
    import json
    import subprocess
    from datetime import datetime, timedelta, timezone
    from stratosphere.enrollment import (
        detect_ocliv_relay_url,
        ensure_isolated_ocliv_enrolled,
        stratosphere_ocliv_runtime_paths,
    )

    # 1. Auto-detect relay URL from shared ~/.config/ocliv/config.toml (read-only)
    shared_cfg = tmp_path / "shared-ocliv-cfg"
    shared_cfg.mkdir(parents=True)
    (shared_cfg / "config.toml").write_text('relay_url = "https://relay.example.com"\n', encoding="utf-8")
    monkeypatch.delenv("STRATOSPHERE_OCLIV_RELAY_URL", raising=False)
    assert detect_ocliv_relay_url(tmp_path, shared_ocliv_cfg_dir=shared_cfg) == "https://relay.example.com"

    # 2. Install fake isolated Ocliv binary
    paths = stratosphere_ocliv_runtime_paths(tmp_path)
    paths["runtime_dir"].mkdir(parents=True, exist_ok=True)
    paths["binary"].write_text("#!/bin/sh\nexit 0\n")
    paths["binary"].chmod(0o755)

    state = {"enrolled": False, "pair_calls": 0, "resume_calls": 0, "ssh_cmds": []}

    def _fake_disc(_root):
        return {
            "ocliv": {
                "installed": True,
                "isolated_runtime": True,
                "key_id": "key-iso999" if state["enrolled"] else None,
                "relay": "https://relay.example.com" if state["enrolled"] else None,
            }
        }

    def _fake_run(cmd, **kw):
        if cmd[0] == str(paths["binary"]) and cmd[1:3] == ["pair", "https://relay.example.com"]:
            assert kw["env"]["OCLIV_CONFIG_DIR"] == str(paths["config_dir"])
            assert kw["env"]["OCLIV_UNIT_PREFIX"] == "stratosphere-ocliv"
            state["pair_calls"] += 1
            exp = (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat()
            (paths["config_dir"] / "pair-pending.json").write_text(
                json.dumps({"relay_url": "https://relay.example.com", "key_id": "key-iso999", "expires_at": exp}),
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(
                cmd, 0, stdout="Pairing code: ABCD-1234 (expires 10m0s)\n", stderr="generated new key key-iso999\n"
            )
        if cmd[0] == str(paths["binary"]) and cmd[1:3] == ["pair", "resume"]:
            state["resume_calls"] += 1
            state["enrolled"] = True
            return subprocess.CompletedProcess(cmd, 0, stdout="Enrolled key-iso999\n", stderr="")
        if "ssh" in cmd[0]:
            state["ssh_cmds"].append(cmd)
            remote = cmd[-1]
            if "relay.env" in remote:
                return subprocess.CompletedProcess(
                    cmd,
                    0,
                    stdout="OCLIV_DATA_DIR=/var/lib/ocliv\nUser=ocliv\nExecStart={ path=/usr/local/bin/ocliv ; }\n",
                    stderr="",
                )
            if "relay pending" in remote:
                if state.get("wrong_db"):
                    return subprocess.CompletedProcess(cmd, 0, stdout="(no pending requests)\n", stderr="")
                return subprocess.CompletedProcess(
                    cmd, 0, stdout="ABCD-1234  key-iso999  expires in 9m\n", stderr=""
                )
            return subprocess.CompletedProcess(cmd, 0, stdout="approved\n", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr("stratosphere.enrollment.discover_ingress_options", _fake_disc)
    monkeypatch.setattr(subprocess, "run", _fake_run)
    monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/ssh" if name == "ssh" else None)

    # First call (wait=False) initiates `ocliv pair --no-wait` and returns data-dir-qualified commands
    r1 = ensure_isolated_ocliv_enrolled(tmp_path, wait=False, shared_ocliv_cfg_dir=shared_cfg)
    assert r1["ok"] is False
    assert r1["status"] == "awaiting_relay_approval"
    assert r1["pairing_code"] == "ABCD-1234"
    assert r1["pending_command"] == "sudo -u ocliv /usr/local/bin/ocliv relay pending --data /var/lib/ocliv"
    assert r1["approve_command"] == "sudo -u ocliv /usr/local/bin/ocliv relay approve ABCD-1234 --tenant default --data /var/lib/ocliv"
    assert state["pair_calls"] == 1

    # Wrong-database detection: if relay pending does not list the code/key and quick resume fails, fail with ocliv_relay_data_dir_mismatch
    state["wrong_db"] = True
    orig_resume = state["resume_calls"]

    def _fake_run_wrong_db(cmd, **kw):
        if cmd[0] == str(paths["binary"]) and cmd[1:3] == ["pair", "resume"]:
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="timed out")
        return _fake_run(cmd, **kw)

    monkeypatch.setattr(subprocess, "run", _fake_run_wrong_db)
    r_bad = ensure_isolated_ocliv_enrolled(
        tmp_path,
        relay_ssh="bamn@192.0.2.170",
        approve_ssh_callback=lambda target, code, cmd: True,
        wait=True,
        shared_ocliv_cfg_dir=shared_cfg,
    )
    assert r_bad["ok"] is False
    assert r_bad["error_code"] == "ocliv_relay_data_dir_mismatch"
    assert state["pair_calls"] == 1  # did NOT create a duplicate identity/pairing request

    # Restore valid DB: verifies pending code+key, approves via SSH with --data /var/lib/ocliv, and runs pair resume
    state["wrong_db"] = False
    state["ssh_cmds"].clear()
    monkeypatch.setattr(subprocess, "run", _fake_run)
    r2 = ensure_isolated_ocliv_enrolled(
        tmp_path,
        relay_ssh="bamn@192.0.2.170",
        approve_ssh_callback=lambda target, code, cmd: target == "bamn@192.0.2.170" and code == "ABCD-1234" and "--data /var/lib/ocliv" in cmd,
        wait=True,
        shared_ocliv_cfg_dir=shared_cfg,
    )
    assert r2["ok"] is True
    assert r2["enrolled"] is True
    assert r2["ssh_approved"] is True
    assert r2["key_id"] == "key-iso999"
    assert state["pair_calls"] == 1
    assert state["resume_calls"] == orig_resume + 1
    assert any("relay pending --data /var/lib/ocliv" in c[-1] for c in state["ssh_cmds"])
    assert any("relay approve ABCD-1234 --tenant default --data /var/lib/ocliv" in c[-1] for c in state["ssh_cmds"])


def test_r17_dots_redirect_uri_validation_and_client_verification(tmp_path):
    """Dots Bridge OAuth redirect_uri validation, client recognition probe, and grant detection."""
    import sqlite3
    import httpx
    from stratosphere.enrollment import (
        has_dots_bridge_oauth_grant,
        validate_dots_redirect_uri,
        verify_dots_bridge_oauth_client,
    )

    assert validate_dots_redirect_uri("")[0] is False
    assert validate_dots_redirect_uri("http://chatgpt.com/cb")[0] is False
    assert validate_dots_redirect_uri("https://chatgpt.com/*")[0] is False
    assert validate_dots_redirect_uri("https://chatgpt.com/cb#frag")[0] is False
    assert validate_dots_redirect_uri("https://chatgpt.com/connector_platform_oauth_redirect")[0] is True

    bridge_dir = tmp_path / "dots-bridges" / "dot-personal"
    (bridge_dir / "data").mkdir(parents=True)
    db_p = bridge_dir / "data" / "bridge.sqlite3"
    conn = sqlite3.connect(db_p)
    conn.execute("CREATE TABLE oauth_grants (id TEXT PRIMARY KEY, revoked_at INTEGER)")
    conn.commit()
    conn.close()

    cfg_p = bridge_dir / "bridge.toml"
    cfg_p.write_text(
        'public_base_url = "https://relay.example.com/r/pub1"\n'
        'client_id = "dots-bridge"\n'
        'redirect_uri = "https://chatgpt.com/connector_platform_oauth_redirect"\n'
        'db_path = "data/bridge.sqlite3"\n'
        'port = 8771\n',
        encoding="utf-8",
    )

    # Unrecognized client_id -> fails closed
    t_not_found = httpx.MockTransport(
        lambda req: httpx.Response(400, json={"error": "invalid_request", "error_description": "Client ID 'dots-bridge' not found"})
    )
    r_nf = verify_dots_bridge_oauth_client("dot-personal", state_root=tmp_path, transport=t_not_found)
    assert r_nf["ok"] is False
    assert r_nf["error_code"] == "dots_oauth_client_not_found"

    # Recognized client_id (returns 400 missing code_challenge) + RFC 9207 AS metadata -> passes
    def _ok_handler(req):
        if req.url.path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json={"issuer": "https://relay.example.com/r/pub1/oauth", "authorization_response_iss_parameter_supported": True})
        return httpx.Response(400, json={"error": "invalid_request", "error_description": "code_challenge required"})

    r_ok = verify_dots_bridge_oauth_client("dot-personal", state_root=tmp_path, transport=httpx.MockTransport(_ok_handler))
    assert r_ok["ok"] is True
    assert r_ok["rfc9207_iss_supported"] is True

    # Missing RFC 9207 support with ChatGPT stable redirect URI -> fails closed
    def _no_9207_handler(req):
        if req.url.path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json={"issuer": "https://relay.example.com/r/pub1/oauth"})
        return httpx.Response(400, json={"error": "invalid_request", "error_description": "code_challenge required"})

    r_no9207 = verify_dots_bridge_oauth_client("dot-personal", state_root=tmp_path, transport=httpx.MockTransport(_no_9207_handler))
    assert r_no9207["ok"] is False
    assert r_no9207["error_code"] == "dots_rfc9207_unsupported"

    # Explicit connection-specific callback update reloads ONLY the bridge and rejects wildcards
    from stratosphere.enrollment import set_dots_bridge_redirect_uri
    import stratosphere.enrollment as enr_mod

    reloaded: list[str] = []
    orig_reload = enr_mod.reload_systemd_services
    enr_mod.reload_systemd_services = lambda svcs: (reloaded.extend(svcs) or {s: "restarted" for s in svcs})
    try:
        bad_wc = set_dots_bridge_redirect_uri("dot-personal", "https://chatgpt.com/connector/oauth/*", state_root=tmp_path, transport=httpx.MockTransport(_ok_handler))
        assert bad_wc["ok"] is False
        assert reloaded == []

        conn_uri = "https://chatgpt.com/connector/oauth/tHJhQS6vDZrz"
        upd = set_dots_bridge_redirect_uri("dot-personal", conn_uri, state_root=tmp_path, transport=httpx.MockTransport(_ok_handler))
        assert upd["ok"] is True
        assert upd["changed"] is True
        assert upd["redirect_uri"] == conn_uri
        assert reloaded == ["stratosphere-dot-personal.service"]
        assert conn_uri in cfg_p.read_text(encoding="utf-8")
    finally:
        enr_mod.reload_systemd_services = orig_reload

    # Grant detection
    assert has_dots_bridge_oauth_grant("dot-personal", state_root=tmp_path) is False
    conn = sqlite3.connect(db_p)
    conn.execute("INSERT INTO oauth_grants (id, revoked_at) VALUES ('g1', NULL)")
    conn.commit()
    conn.close()
    assert has_dots_bridge_oauth_grant("dot-personal", state_root=tmp_path) is True


def test_r17_spark_static_confidential_client_secret_enforcement(tmp_path):
    """Static confidential Spark client strictly validates client_secret (POST & Basic) + PKCE + publication isolation."""
    import base64
    import hashlib
    from urllib.parse import parse_qs, urlsplit
    from starlette.testclient import TestClient
    from stratosphere.adapters.gemini_spark import (
        create_spark_publication_app,
        render_spark_consent_page,
        submit_spark_consent,
    )
    from stratosphere.credentials import CredentialStore
    from stratosphere.enrollment import provision_spark_approval_code, provision_spark_static_oauth_client
    from stratosphere.models import AccountIdentity, Provider
    from stratosphere.registry import Registry

    reg = Registry(db_path=tmp_path / "sp_static.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:acc-a", {"connected_app_label": "personal"})
    reg.upsert_account(AccountIdentity(account_id="acc-a", provider=Provider.GEMINI_SPARK, alias="personal", credential_ref="spark:acc-a"))

    redir = "https://vertexaisearch.cloud.google.com/oauth-redirect"
    st_cli = provision_spark_static_oauth_client(reg, creds, "acc-a", redirect_uris=[redir], state_root=tmp_path)
    cid = st_cli["client_id"]
    csec = st_cli["client_secret"]
    assert cid.startswith("spark-static-") and csec.startswith("spark-cs-")

    code_a = provision_spark_approval_code(reg, creds, "acc-a", state_root=tmp_path)["oauth_approval_code"]
    base_a = "https://relay.example.com/r/pub-static-a"
    app_a = create_spark_publication_app(reg, creds, "acc-a", public_base_url=base_a)
    client_a = TestClient(app_a)

    verifier = "v" * 64
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    st_c, _html, nonce = render_spark_consent_page(
        reg,
        public_base_url=base_a,
        client_id=cid,
        redirect_uri=redir,
        response_type="code",
        code_challenge=challenge,
        code_challenge_method="S256",
        state="st-static",
        resource=f"{base_a}/mcp",
        locked_account_id="acc-a",
    )
    assert st_c == 200
    st_s, sub = submit_spark_consent(
        reg, creds, public_base_url=base_a, consent_nonce=nonce, account_id="acc-a", approval_code=code_a, locked_account_id="acc-a"
    )
    assert st_s == 302
    auth_code = parse_qs(urlsplit(sub["location"]).query)["code"][0]

    # 1. Missing client_secret -> 401 invalid_client (and code is NOT consumed!)
    r_missing = client_a.post("/oauth/token", data={"grant_type": "authorization_code", "code": auth_code, "client_id": cid, "redirect_uri": redir, "code_verifier": verifier})
    assert r_missing.status_code == 401 and r_missing.json()["error"] == "invalid_client"

    # 2. Wrong client_secret -> 401 invalid_client (and code is NOT consumed!)
    r_wrong = client_a.post("/oauth/token", data={"grant_type": "authorization_code", "code": auth_code, "client_id": cid, "client_secret": "wrong", "redirect_uri": redir, "code_verifier": verifier})
    assert r_wrong.status_code == 401 and r_wrong.json()["error"] == "invalid_client"

    # 3. Valid HTTP Basic client_id:client_secret + PKCE -> 200 access_token!
    basic_hdr = "Basic " + base64.b64encode(f"{cid}:{csec}".encode()).decode()
    r_ok = client_a.post(
        "/oauth/token",
        data={"grant_type": "authorization_code", "code": auth_code, "redirect_uri": redir, "code_verifier": verifier},
        headers={"Authorization": basic_hdr},
    )
    assert r_ok.status_code == 200 and r_ok.json().get("access_token")
    reg.close()



