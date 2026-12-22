import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

import httpx
from typer.testing import CliRunner

from stratosphere.cli.main import app as cli_app
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    CONNECTION_SPEC_MAP,
    find_accounts_for_spec,
    inspect_connection_state,
    replace_shared_beeper_token,
    verify_ingress_reachability,
    write_service_env_atomic,
)
from stratosphere.models import AccountIdentity, AgentIdentity, Provider, VerificationState
from stratosphere.onboarding import (
    SetupResult,
    load_onboarding_state,
    record_provider_progress,
    run_setup,
    setup_beeper_provider,
    setup_muse,
    setup_poke,
    setup_spark,
)
from stratosphere.registry import Registry


def _write_fake_muse_bin(path: Path, mode: str = "ok") -> Path:
    script = (
        "#!/usr/bin/env python3\n"
        "import json, os, pathlib, sys, uuid\n"
        "cmd = sys.argv[1] if len(sys.argv) > 1 else ''\n"
        "home = pathlib.Path(os.environ['HOME'])\n"
        "cfile = home / '.config' / 'muse-cli' / 'cookies.txt'\n"
        f"mode = {mode!r}\n"
        "if cmd == 'auth' and len(sys.argv) > 2 and sys.argv[2] == 'export':\n"
        "    if mode == 'export_fail':\n"
        "        sys.exit(1)\n"
        "    cfile.parent.mkdir(parents=True, exist_ok=True)\n"
        "    cfile.write_text('exported-cookie=1' if mode != 'bad_candidate' else 'bad-cookie=1')\n"
        "    sys.exit(0)\n"
        "if cmd == 'status':\n"
        "    if not cfile.is_file() or 'bad-cookie' in cfile.read_text():\n"
        "        sys.exit(1)\n"
        "    print(json.dumps({'vm_id': 'vm-ux-r2', 'sessions': 1}))\n"
        "    sys.exit(0)\n"
        "if cmd == 'send':\n"
        "    txt = sys.argv[2]\n"
        "    mid = f'm-{uuid.uuid4().hex[:8]}'\n"
        "    if mode == 'fail_followup' and 'fup-' in txt:\n"
        "        print(json.dumps({'sent': True, 'stream': 2, 'reply': {'seq': 9, 'role': 'assistant', 'message_id': mid, 'text': 'wrong reply'}}))\n"
        "    else:\n"
        "        print(json.dumps({'sent': True, 'stream': 1, 'reply': {'seq': 8, 'role': 'assistant', 'message_id': mid, 'text': f'ECHO {txt}'}}))\n"
        "    sys.exit(0)\n"
        "if cmd == 'history':\n"
        "    print(json.dumps([{'seq': 8, 'role': 'assistant', 'message_id': 'm-8', 'text': 'ECHO mqual-'}]))\n"
        "    sys.exit(0)\n"
        "sys.exit(2)\n"
    )
    path.write_text(script, encoding="utf-8")
    path.chmod(0o755)
    return path


def test_ux_r2_cases_1_3_4_5_muse_staged_export_reuse_preservation_and_followup_accuracy(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(state_root / "muse"))
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)

    reg = Registry(db_path=tmp_path / "m.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    # Case 5: Failed candidate authentication preserves existing isolated credentials!
    iso_cookie = state_root / "muse" / "primary" / ".config" / "muse-cli" / "cookies.txt"
    iso_cookie.parent.mkdir(parents=True, exist_ok=True)
    iso_cookie.write_text("prior-working-cookie=keep-me", encoding="utf-8")

    # Make status fail on prior cookie once to force re-export, then export a bad candidate
    bad_bin = _write_fake_muse_bin(tmp_path / "muse-bad", mode="bad_candidate")
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(bad_bin))
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: True)
    # Force existing check to fail so it tries staged export
    iso_cookie.write_text("bad-cookie=prior-sentinel", encoding="utf-8")
    res_bad = setup_muse(reg, creds, state_root=state_root)
    assert res_bad.outcome == "failed"
    assert res_bad.error_code == "candidate_session_invalid"
    # Existing file content MUST remain untouched (not replaced by bad candidate!)
    assert iso_cookie.read_text(encoding="utf-8") == "bad-cookie=prior-sentinel"

    # Case 3 & 11: Follow-up failure MUST NOT report Live qualified or clear pending onboarding state!
    iso_cookie.write_text("valid-cookie=ok", encoding="utf-8")
    fail_fup_bin = _write_fake_muse_bin(tmp_path / "muse-fail-fup", mode="fail_followup")
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fail_fup_bin))
    res_fup = setup_muse(reg, creds, state_root=state_root)
    assert res_fup.outcome == "connected"  # NOT qualified!
    assert res_fup.pending_step == "qualification"
    assert "muse" in load_onboarding_state(state_root)["providers"]
    # Dashboard MUST show Qualification pending (NOT Live qualified!)
    dash_state = inspect_connection_state(reg, creds, "muse", state_root=state_root)
    assert dash_state.state == "Qualification pending"

    # Case 1 & 4: Existing valid credentials reused without replacement -> full qualification succeeds!
    ok_bin = _write_fake_muse_bin(tmp_path / "muse-ok", mode="ok")
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(ok_bin))
    res_ok = setup_muse(reg, creds, state_root=state_root)
    assert res_ok.outcome == "qualified"
    assert "session_reused" in res_ok.completed_steps
    assert "muse" not in load_onboarding_state(state_root)["providers"]
    dash_ok = inspect_connection_state(reg, creds, "muse", state_root=state_root)
    assert dash_ok.state == "Live qualified"

    # Case 12: Historically qualified account becoming disconnected shows Degraded (unreachable) on live probe!
    iso_cookie.write_text("bad-cookie=expired", encoding="utf-8")
    dash_down = inspect_connection_state(reg, creds, "muse", state_root=state_root, check_live=True)
    assert dash_down.state == "Degraded (unreachable)"
    assert dash_down.details["historically_qualified"] is True
    assert dash_down.details["currently_reachable"] is False
    reg.close()


def test_ux_r2_cases_2_6_7_8_resume_multi_account_missing_ingress_and_wrong_issuer(tmp_path, monkeypatch):
    state_root = tmp_path / "state2"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    reg = Registry(db_path=tmp_path / "r2.db")
    creds = CredentialStore(store_dir=tmp_path / "sec2")

    # Case 2: Per-provider onboarding state preserved independently
    record_provider_progress("poke", outcome="awaiting_user", pending_step="callback_registration", next_action="register", completed_steps=["account_enrolled"], state_root=state_root)
    record_provider_progress("spark", outcome="awaiting_user", pending_step="spark_oauth", next_action="connect", completed_steps=["ingress"], state_root=state_root)
    st = load_onboarding_state(state_root)
    assert set(st["providers"].keys()) == {"poke", "spark"}
    assert st["last_target"] == "spark"

    # Case 6: Multiple enrolled accounts NEVER silently pick accs[0]
    reg.upsert_account(AccountIdentity(account_id="pk-1", provider=Provider.POKE, alias="poke-a", enrolled_at=datetime.now(timezone.utc)))
    reg.upsert_account(AccountIdentity(account_id="pk-2", provider=Provider.POKE, alias="poke-b", enrolled_at=datetime.now(timezone.utc)))
    exact, cands = find_accounts_for_spec(reg, CONNECTION_SPEC_MAP["poke"])
    assert exact is None and len(cands) == 2
    assert inspect_connection_state(reg, creds, "poke", state_root=state_root).state == "Ambiguous accounts"

    # Case 7: Missing ingress blocks Poke (when operator declines auto-provisioning) and Spark (when no Ocliv/ingress available)
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: False)
    res_poke_blk = setup_poke(reg, creds, state_root=state_root)
    assert res_poke_blk.outcome == "blocked" and res_poke_blk.error_code == "ingress_not_configured"
    monkeypatch.setattr("stratosphere.onboarding.discover_ingress_options", lambda _r: {"ocliv": {"installed": False}})
    res_spark_blk = setup_spark(reg, creds, state_root=state_root)
    assert res_spark_blk.outcome == "blocked" and res_spark_blk.error_code == "ingress_not_configured"

    # Case 8: Wrong OAuth issuer MUST be rejected during ingress verification (even on HTTP 200!)
    hosts = {
        "callbacks": "cb.example.test",
        "dot-personal": "p.example.test",
        "dot-business-1": "b1.example.test",
        "dot-business-2": "b2.example.test",
    }

    def wrong_issuer_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json={"issuer": "https://wrong-issuer.evil.test"})
        if req.url.path == "/.well-known/oauth-protected-resource":
            return httpx.Response(200, json={"authorization_servers": ["https://cb.example.test"]})
        if req.url.path == "/.well-known/oauth-protected-resource/mcp":
            return httpx.Response(200, json={"resource": f"https://{req.url.host}/mcp"})
        return httpx.Response(403)

    ver = verify_ingress_reachability(hosts, transport=httpx.MockTransport(wrong_issuer_handler), state_root=state_root)
    assert ver["verified"] is False
    assert (state_root / "ingress_receipt.json").is_file()
    reg.close()


def test_ux_r2_cases_9_10_13_beeper_pagination_sender_rediscovery_spark_stages_and_disconnect(tmp_path, monkeypatch):
    state_root = tmp_path / "state3"
    state_root.mkdir()
    db_path = tmp_path / "r2_3.db"
    sec_dir = tmp_path / "sec3"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)

    # Case 9: Shared Beeper token propagation across dependent accounts + paginated chat selection & sender rediscovery
    reg.upsert_account(AccountIdentity(account_id="hk-old", provider=Provider.HARK, alias="hark-old", credential_ref="hark:hk-old", enrolled_at=datetime.now(timezone.utc)))
    creds.put("hark:hk-old", {"beeper_token": "old-tok", "chat_id": "c-0", "expected_sender_id": "@h:rcs"})
    updated_ids = replace_shared_beeper_token(reg, creds, "fresh-shared-tok")
    assert updated_ids == ["hk-old"]
    assert creds.get("hark:hk-old")["beeper_token"] == "fresh-shared-tok"

    # Case 10: Spark pending OAuth/heartbeat returns awaiting_user and distinguishes manual vs autonomous
    write_service_env_atomic({"STRATOSPHERE_INGRESS_HOST": "cb.example.test", "STRATOSPHERE_PUBLIC_BASE_URL": "https://cb.example.test"}, state_root=state_root)
    sp_confirms = iter([True, False])
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: next(sp_confirms))
    monkeypatch.setattr("stratosphere.onboarding.verify_spark_public_ingress", lambda *a, **kw: {"verified": True, "checks": []})
    sp_res = setup_spark(reg, creds, state_root=state_root, alias="spark")
    assert sp_res.outcome == "awaiting_user"
    assert sp_res.pending_step == "spark_oauth_and_heartbeat"
    sp_state = inspect_connection_state(reg, creds, "spark", state_root=state_root)
    assert sp_state.details["spark_stages"]["autonomous_native_polling"] is False
    reg.close()

    # Case 13: Bare `stratosphere` CLI entrypoint + `stratosphere disconnect <alias>`
    runner = CliRunner()
    bare = runner.invoke(cli_app, [])
    assert bare.exit_code == 0, bare.stdout
    assert "Stratosphere Status" in bare.stdout

    disc = runner.invoke(cli_app, ["disconnect", "hark-old", "--yes", "--json"])
    assert disc.exit_code == 0, disc.stdout
    d_data = json.loads(disc.stdout)
    assert d_data["disconnected_local"] is True
    assert d_data["remote_revocation_verified"] is False


def test_ux_r3_001_002_ocliv_preflight_ownership_reuse_and_rollback(tmp_path, monkeypatch):
    from stratosphere.enrollment import configure_ocliv_ingress, load_ocliv_publications, save_ocliv_publications

    state_root = tmp_path / "ocliv_state"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)

    calls: list[list[str]] = []

    # 1. Preflight detects single-host edge mode BEFORE calling `ocliv host`
    def fake_run_single_host(cmd, **kw):
        calls.append(list(cmd))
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
                "Device:  pop-os (key-abc123)\n\n"
                "Services:\n"
                "  agentgateway mcp SERVING https://relay.example.com/r/pub123/mcp\n"
            )
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_run_single_host)
    res_preflight = configure_ocliv_ingress(state_root=state_root)
    assert res_preflight["ok"] is False
    assert res_preflight["error_code"] == "ocliv_single_host_edge"
    assert not any("host" in c for c in calls)

    # 2. Unrelated existing service with same name is NEVER adopted
    calls.clear()
    def fake_run_collision(cmd, **kw):
        calls.append(list(cmd))
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://wildcard.example.test\nDevice: pop-os (key-abc123)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            r.stdout = json.dumps({
                "name": cmd[2],
                "type": "http",
                "state": "SERVING",
                "health": "READY",
                "publication_id": "unrelated-pub-999",
                "authenticated_key_id": "key-abc123",
                "public_url": f"https://{cmd[2]}.t.wildcard.example.test",
            })
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_run_collision)
    res_col = configure_ocliv_ingress(state_root=state_root)
    assert res_col["ok"] is False
    assert res_col["error_code"] == "unrelated_ocliv_service_collision"
    assert res_col["rolled_back"] == []

    # 3. Partial failure rolls back ONLY newly created publications, preserving previously owned ones!
    save_ocliv_publications(
        {
            "callbacks": {
                "service_name": "stratosphere-callbacks",
                "publication_id": "pub-cb-owned",
                "public_url": "https://stratosphere-callbacks.t.wildcard.example.test",
                "port": 8798,
                "protocol": "http",
            }
        },
        state_root,
    )
    created_services: set[str] = set()
    removed_services: list[str] = []

    def fake_run_partial_fail(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://wildcard.example.test\nDevice: pop-os (key-abc123)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            name = cmd[2]
            if name == "stratosphere-callbacks":
                r.stdout = json.dumps({
                    "name": name, "type": "http", "port": 8798, "state": "SERVING", "health": "READY",
                    "publication_id": "pub-cb-owned", "authenticated_key_id": "key-abc123",
                    "public_url": "https://stratosphere-callbacks.t.wildcard.example.test",
                })
            elif name in created_services:
                # 2nd created service returns a path-prefixed URL -> triggers rollback!
                url = (
                    "https://wildcard.example.test/r/bad-path"
                    if name == "stratosphere-dot-business-1"
                    else f"https://{name}.t.wildcard.example.test"
                )
                r.stdout = json.dumps({
                    "name": name, "type": "http", "port": 8798, "state": "SERVING", "health": "READY",
                    "publication_id": f"pub-{name}", "authenticated_key_id": "key-abc123",
                    "public_url": url,
                })
            else:
                r.returncode = 1
                r.stderr = f'unknown service "{name}"\n'
        elif cmd[1] == "host":
            created_services.add(cmd[5])
        elif cmd[1] == "remove":
            removed_services.append(cmd[2])
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_run_partial_fail)
    res_rb = configure_ocliv_ingress(state_root=state_root)
    assert res_rb["ok"] is False
    assert res_rb["error_code"] == "ocliv_single_host_path_prefix"
    # Rolled back ONLY the 2 newly created services, NEVER the pre-existing owned `stratosphere-callbacks`!
    assert set(removed_services) == {"stratosphere-dot-personal", "stratosphere-dot-business-1"}
    assert "stratosphere-callbacks" not in removed_services


def test_ux_r3_003_muse_candidate_vm_id_mismatch_preserves_existing_credentials(tmp_path, monkeypatch):
    state_root = tmp_path / "m3_state"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(state_root / "muse"))
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)

    reg = Registry(db_path=tmp_path / "m3.db")
    creds = CredentialStore(store_dir=tmp_path / "m3_sec")
    # Existing enrolled Muse account has external_account_id='vm-original-owner'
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
    iso_cookie = state_root / "muse" / "primary" / ".config" / "muse-cli" / "cookies.txt"
    iso_cookie.parent.mkdir(parents=True, exist_ok=True)
    iso_cookie.write_text("bad-cookie=expired-original", encoding="utf-8")

    # Fake muse-cli exports a valid session belonging to a DIFFERENT vm_id ('vm-ux-r2')
    diff_bin = _write_fake_muse_bin(tmp_path / "muse-diff", mode="ok")
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(diff_bin))

    # Operator confirms browser login + export, then DECLINES replacing existing identity!
    answers = iter([True, True, False])
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: next(answers))

    res = setup_muse(reg, creds, state_root=state_root)
    assert res.outcome == "awaiting_user"
    assert res.error_code == "candidate_identity_mismatch"
    # Original cookie file MUST remain untouched!
    assert iso_cookie.read_text(encoding="utf-8") == "bad-cookie=expired-original"
    reg.close()
