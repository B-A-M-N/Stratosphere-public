import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    _validate_ocliv_publication_metadata,
    configure_ocliv_ingress,
    inspect_connection_state,
    load_ocliv_publications,
    read_service_env,
    verify_poke_public_callback,
)
from stratosphere.ingress_proxy import create_restricted_ingress_app
from stratosphere.models import AccountIdentity, Provider, VerificationState
from stratosphere.onboarding import setup_muse, setup_poke
from stratosphere.registry import Registry


def _write_fake_muse_bin(path: Path) -> Path:
    script = (
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, sys, uuid\n"
        "cmd = sys.argv[1] if len(sys.argv) > 1 else ''\n"
        "home = pathlib.Path(os.environ['HOME'])\n"
        "cfile = home / '.config' / 'muse-cli' / 'cookies.txt'\n"
        "if cmd == 'auth' and len(sys.argv) > 2 and sys.argv[2] == 'export':\n"
        "    cfile.parent.mkdir(parents=True, exist_ok=True)\n"
        "    cfile.write_text('exported-cookie=1')\n"
        "    sys.exit(0)\n"
        "if cmd == 'status':\n"
        "    if not cfile.is_file() or 'bad-cookie' in cfile.read_text():\n"
        "        sys.exit(1)\n"
        "    print(json.dumps({'vm_id': 'vm-ux-r2', 'sessions': 1}))\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)
    return path


def test_ux_r4_001_poke_decoupled_from_dots_and_single_host_ocliv_compatible(tmp_path, monkeypatch):
    state_root = tmp_path / "r4_state"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)

    hosted = {"poke": False}

    def fake_run(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = (
                "Relay:   https://relay.example.com\n"
                "Device:  pop-os (key-408195395ec2756e)\n\n"
                "Services:\n"
                "  agentgateway mcp SERVING https://relay.example.com/r/jr8x2Txyoa1jPs22CROuBQ/mcp\n"
            )
        elif cmd[1] == "status" and len(cmd) >= 3 and cmd[2] == "stratosphere-poke":
            if not hosted["poke"]:
                r.returncode = 1
                r.stderr = 'unknown service "stratosphere-poke"\n'
            else:
                r.stdout = json.dumps({
                    "name": "stratosphere-poke",
                    "type": "http",
                    "port": 8798,
                    "state": "SERVING",
                    "health": "READY",
                    "publication_id": "pub-poke-1",
                    "lease_id": "lse-poke-1",
                    "authenticated_key_id": "key-408195395ec2756e",
                    "public_url": "https://relay.example.com/r/pub-poke-1",
                })
        elif cmd[1] == "host":
            hosted["poke"] = True
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_run)

    # Poke succeeds on single-host Ocliv WITHOUT requiring Dots' 3 origin-only hosts!
    res = configure_ocliv_ingress(roles=("poke",), state_root=state_root)
    assert res["ok"] is True
    assert res["urls"]["poke"] == "https://relay.example.com/r/pub-poke-1"
    env = read_service_env(state_root)
    assert env["STRATOSPHERE_POKE_CALLBACK_BASE_URL"] == "https://relay.example.com/r/pub-poke-1"
    assert env["STRATOSPHERE_POKE_CALLBACK_HOST"] == "relay.example.com"
    assert load_ocliv_publications(state_root)["poke"]["publication_id"] == "pub-poke-1"

    # Poke is now ready for auth while Spark remains independently awaiting origin-only ingress
    reg = Registry(db_path=tmp_path / "r4.db")
    creds = CredentialStore(store_dir=tmp_path / "r4_sec")
    assert inspect_connection_state(reg, creds, "poke", state_root=state_root).state == "Awaiting authentication"
    assert inspect_connection_state(reg, creds, "spark", state_root=state_root).state == "Awaiting ingress authorization"
    reg.close()

    # Restricted ingress proxy in "poke" role allows ONLY POST /v1/callbacks/poke/{id}/mcp
    proxy_app = create_restricted_ingress_app(
        host_routes={"relay.example.com": ("poke", "http://127.0.0.1:8799")},
        http_transport_factory=lambda _u: httpx.MockTransport(lambda _req: httpx.Response(200, json={"ok": True})),
    )
    client = TestClient(proxy_app)
    hdr = {"Host": "relay.example.com"}
    assert client.post("/v1/callbacks/poke/poke-123/mcp", headers=hdr, json={}).status_code == 200
    assert client.get("/v1/accounts", headers=hdr).status_code == 403
    assert client.get("/v1/agents", headers=hdr).status_code == 403
    assert client.get("/v1/operations/unresolved", headers=hdr).status_code == 403
    assert client.get("/.well-known/oauth-authorization-server", headers=hdr).status_code == 403
    assert client.post("/v1/callbacks/spark/spark-123/mcp", headers=hdr, json={}).status_code == 403


def test_ux_r4_002_003_004_ocliv_status_classification_strict_new_pub_validation_and_full_rollback(tmp_path, monkeypatch):
    state_root = tmp_path / "r4_rb"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)

    # 1. Query failure (NOT "unknown service") MUST NOT be treated as not_found and MUST NOT call `ocliv host`
    host_called = {"n": 0}
    def fake_query_fail(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-abc)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            r.returncode = 1
            r.stderr = "relay unreachable: dial tcp timeout"
        elif cmd[1] == "host":
            host_called["n"] += 1
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_query_fail)
    r_qf = configure_ocliv_ingress(roles=("poke",), state_root=state_root)
    assert r_qf["ok"] is False and r_qf["error_code"] == "ocliv_status_query_failed"
    assert host_called["n"] == 0

    # 2. Malformed JSON MUST NOT be treated as not_found
    def fake_malformed(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-abc)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            r.stdout = "{not-json"
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_malformed)
    r_mf = configure_ocliv_ingress(roles=("poke",), state_root=state_root)
    assert r_mf["ok"] is False and r_mf["error_code"] == "ocliv_status_malformed"

    # 3. Newly created publication with missing health fails strict validation & rolls back via exact publication_id!
    created = {"ok": False}
    removed: list[str] = []
    def fake_bad_new(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-abc)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            if not created["ok"]:
                r.returncode = 1
                r.stderr = 'unknown service "stratosphere-poke"\n'
            else:
                # Missing 'health' field -> MUST fail closed (no bypass!)
                r.stdout = json.dumps({
                    "name": "stratosphere-poke",
                    "type": "http",
                    "state": "SERVING",
                    "publication_id": "pub-bad-new",
                    "authenticated_key_id": "key-abc",
                    "public_url": "https://relay.example.com/r/pub-bad-new",
                })
        elif cmd[1] == "host":
            created["ok"] = True
        elif cmd[1] == "remove":
            removed.append(cmd[2])
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_bad_new)
    r_bad = configure_ocliv_ingress(roles=("poke",), state_root=state_root)
    assert r_bad["ok"] is False and r_bad["error_code"] == "ocliv_service_unhealthy"
    assert removed == ["stratosphere-poke"]


def test_ux_r4_005_muse_identity_replacement_enrolls_separate_account_preserving_original(tmp_path, monkeypatch):
    state_root = tmp_path / "m4_state"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(state_root / "muse"))
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)

    reg = Registry(db_path=tmp_path / "m4.db")
    creds = CredentialStore(store_dir=tmp_path / "m4_sec")
    reg.upsert_account(
        AccountIdentity(
            account_id="acc-m-orig",
            provider=Provider.META_MUSE,
            alias="muse",
            external_account_id="vm-original-owner",
            enrolled_at=datetime.now(timezone.utc),
            verification_status=VerificationState.DEGRADED.value,
        )
    )
    orig_cookie = state_root / "muse" / "primary" / ".config" / "muse-cli" / "cookies.txt"
    orig_cookie.parent.mkdir(parents=True, exist_ok=True)
    orig_cookie.write_text("bad-cookie=original-preserved", encoding="utf-8")

    diff_bin = _write_fake_muse_bin(tmp_path / "muse-diff-r4")
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(diff_bin))

    # Operator confirms login, export, connecting as separate account, and skips qualification
    answers = iter([True, True, True, False])
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: next(answers))

    res = setup_muse(reg, creds, state_root=state_root)
    assert res.outcome == "connected"
    assert res.account_id != "acc-m-orig"
    # Original account and its primary profile cookie MUST remain completely untouched!
    assert orig_cookie.read_text(encoding="utf-8") == "bad-cookie=original-preserved"
    assert reg.get_account("acc-m-orig").external_account_id == "vm-original-owner"
    new_acc = reg.get_account(res.account_id)
    assert new_acc is not None and new_acc.external_account_id == "vm-ux-r2"
    reg.close()


def test_ux_r5_001_ocliv_strict_validation_requires_port_loopback_and_local_key():
    base_info = {
        "name": "stratosphere-poke",
        "type": "http",
        "port": 8798,
        "state": "SERVING",
        "health": "READY",
        "publication_id": "pub-r5-1",
        "authenticated_key_id": "key-local-1",
        "public_url": "https://relay.example.com/r/pub-r5-1",
    }
    ok, code, _ = _validate_ocliv_publication_metadata(
        base_info, svc_name="stratosphere-poke", proxy_port=8798, local_key_id="key-local-1", require_origin_only=False
    )
    assert ok is True and code == "ok"

    # Missing port MUST fail closed (no bypass)
    no_port = dict(base_info)
    no_port.pop("port")
    ok, code, _ = _validate_ocliv_publication_metadata(
        no_port, svc_name="stratosphere-poke", proxy_port=8798, local_key_id="key-local-1", require_origin_only=False
    )
    assert ok is False and code == "ocliv_missing_destination_port"

    # Non-loopback destination host MUST fail closed
    bad_host = dict(base_info, local_host="10.0.0.5")
    ok, code, _ = _validate_ocliv_publication_metadata(
        bad_host, svc_name="stratosphere-poke", proxy_port=8798, local_key_id="key-local-1", require_origin_only=False
    )
    assert ok is False and code == "ocliv_destination_not_loopback"

    # Missing local_key_id MUST fail closed (no conditional skip of key verification)
    ok, code, _ = _validate_ocliv_publication_metadata(
        base_info, svc_name="stratosphere-poke", proxy_port=8798, local_key_id=None, require_origin_only=False
    )
    assert ok is False and code == "ocliv_missing_local_key_id"


def test_ux_r5_002_rollback_never_removes_unknown_pub_id_and_reloads_only_affected_services(tmp_path, monkeypatch):
    state_root = tmp_path / "r5_rb"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)

    # Case A: Post-create status fails -> expected_pub_id is empty -> MUST NOT call `ocliv remove`; MUST record reconciliation
    removed_calls: list[str] = []
    hosted = {"done": False}

    def fake_unknown_pub(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-r5)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            if not hosted["done"]:
                r.returncode = 1
                r.stderr = 'unknown service "stratosphere-poke"\n'
            else:
                # Post-create status fails (transient relay error) -> unknown pub_id!
                r.returncode = 1
                r.stderr = "relay timeout"
        elif cmd[1] == "host":
            hosted["done"] = True
        elif cmd[1] == "remove":
            removed_calls.append(cmd[2])
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_unknown_pub)
    res_a = configure_ocliv_ingress(roles=("poke",), state_root=state_root)
    assert res_a["ok"] is False
    assert removed_calls == []
    assert len(res_a["unresolved_reconciliation"]) == 1
    rec_file = state_root / "ocliv_reconciliation.json"
    assert rec_file.is_file()
    assert (rec_file.stat().st_mode & 0o777) == 0o600
    recs = json.loads(rec_file.read_text(encoding="utf-8"))
    assert recs[0]["service_name"] == "stratosphere-poke"
    assert recs[0]["reason"] == "unknown_publication_id_prohibits_auto_removal"

    # Case B: Poke reload failure restores service.env and reloads ONLY affected Poke services (NOT Dots services)
    state_b = tmp_path / "r5_rb_b"
    state_b.mkdir()
    orig_env = "STRATOSPHERE_POKE_CALLBACK_BASE_URL=https://old.example\n"
    (state_b / "service.env").write_text(orig_env, encoding="utf-8")

    reloaded_batches: list[list[str]] = []

    def fake_reload(units):
        reloaded_batches.append(list(units))
        if len(reloaded_batches) == 1:
            return {units[0]: "error: unit failed"}
        return {u: "restarted" for u in units}

    hosted_b = {"done": False}
    removed_b: list[str] = []

    def fake_poke_ok_then_reload_fail(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-r5)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            if not hosted_b["done"]:
                r.returncode = 1
                r.stderr = 'unknown service "stratosphere-poke"\n'
            else:
                r.stdout = json.dumps({
                    "name": "stratosphere-poke",
                    "type": "http",
                    "port": 8798,
                    "state": "SERVING",
                    "health": "READY",
                    "publication_id": "pub-r5-b",
                    "authenticated_key_id": "key-r5",
                    "public_url": "https://relay.example.com/r/pub-r5-b",
                })
        elif cmd[1] == "host":
            hosted_b["done"] = True
        elif cmd[1] == "remove":
            removed_b.append(cmd[2])
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_poke_ok_then_reload_fail)
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", fake_reload)
    res_b = configure_ocliv_ingress(roles=("poke",), state_root=state_b)
    assert res_b["ok"] is False and res_b["error_code"] == "service_reload_failed"
    assert removed_b == ["stratosphere-poke"]
    assert (state_b / "service.env").read_text(encoding="utf-8") == orig_env
    # Only stratosphere.service & stratosphere-ingress-proxy.service were reloaded on rollback (no Dots units!)
    assert len(reloaded_batches) == 2
    assert reloaded_batches[1] == ["stratosphere.service", "stratosphere-ingress-proxy.service"]


def test_ux_r5_003_poke_public_callback_verification_and_setup_fail_closed(tmp_path, monkeypatch):
    # 1. Passing transport: unauth -> 401, auth ping/initialize/tools/list -> valid JSON-RPC 2.0, private routes -> 403
    def ok_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/v1/callbacks/poke/acc-p1/mcp"):
            if req.headers.get("authorization") == "Bearer tok-secret":
                payload = json.loads(req.content.decode("utf-8"))
                method = payload.get("method")
                rid = payload.get("id")
                if method == "ping":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": rid, "result": {}})
                if method == "initialize":
                    return httpx.Response(
                        200,
                        json={
                            "jsonrpc": "2.0",
                            "id": rid,
                            "result": {"protocolVersion": "2024-11-05", "serverInfo": {"name": "stratosphere-poke", "version": "0.1"}},
                        },
                    )
                if method == "tools/list":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": rid, "result": {"tools": [{"name": "poke_reply"}]}})
            return httpx.Response(401, json={"detail": "unauthorized"})
        if req.url.path.endswith("/v1/accounts") or req.url.path.endswith("/v1/operations/unresolved"):
            return httpx.Response(403, json={"detail": "forbidden"})
        return httpx.Response(404)

    vr_ok = verify_poke_public_callback(
        "https://relay.example.com/r/pub-poke-1",
        account_id="acc-p1",
        callback_token="tok-secret",
        transport=httpx.MockTransport(ok_handler),
    )
    assert vr_ok["verified"] is True
    assert all(c["ok"] for c in vr_ok["checks"])

    # 2. Failing transport: private route leaks 200 -> MUST fail closed
    def leaky_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/v1/accounts"):
            return httpx.Response(200, json=[])
        if req.url.path.endswith("/v1/callbacks/poke/acc-p1/mcp"):
            return httpx.Response(401)
        return httpx.Response(403)

    vr_bad = verify_poke_public_callback(
        "https://relay.example.com/r/pub-poke-1",
        account_id="acc-p1",
        callback_token="tok-secret",
        transport=httpx.MockTransport(leaky_handler),
    )
    assert vr_bad["verified"] is False
    assert vr_bad["error_code"] == "poke_public_callback_verification_failed"

    # 3. setup_poke fails fast before instructing user to register callback if public callback verification fails
    state_root = tmp_path / "r5_poke"
    state_root.mkdir()
    (state_root / "service.env").write_text(
        "STRATOSPHERE_POKE_CALLBACK_BASE_URL=https://relay.example.com/r/pub-poke-1\n"
        "STRATOSPHERE_POKE_CALLBACK_HOST=relay.example.com\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr(
        "stratosphere.onboarding.verify_poke_public_callback",
        lambda *a, **kw: {
            "verified": False,
            "error_code": "poke_public_callback_verification_failed",
            "checks": [
                {
                    "label": "poke_unauth_rejected",
                    "url": "https://relay.example.com/r/pub-poke-1/v1/callbacks/poke/acc-p-r5/mcp",
                    "ok": False,
                    "status": 502,
                }
            ],
        },
    )

    reg = Registry(db_path=tmp_path / "r5_poke.db")
    creds = CredentialStore(store_dir=tmp_path / "r5_poke_sec")
    reg.upsert_account(
        AccountIdentity(
            account_id="acc-p-r5",
            provider=Provider.POKE,
            alias="poke",
            credential_ref="acc-p-r5",
            enrolled_at=datetime.now(timezone.utc),
            verification_status=VerificationState.DEGRADED.value,
        )
    )
    creds.put("acc-p-r5", {"api_key": "pk_live_test_key", "callback_token": "tok-r5-secret"})
    res = setup_poke(reg, creds, state_root=state_root)
    assert res.outcome == "failed"
    assert res.error_code == "poke_public_callback_verification_failed"
    reg.close()

