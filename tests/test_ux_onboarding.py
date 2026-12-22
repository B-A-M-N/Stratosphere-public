import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pytest
from typer.testing import CliRunner

from stratosphere.cli.main import app as cli_app
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    AmbiguousTargetError,
    TargetNotFoundError,
    apply_ingress_config,
    discover_beeper_sender_candidates,
    enroll_dot_from_bridge,
    get_shared_beeper_token,
    inspect_all_connections,
    list_beeper_chats,
    read_service_env,
    resolve_account_target,
    resolve_agent_target,
    run_qualification_sequence,
    save_shared_beeper_token,
    validate_four_hostnames,
    verify_ingress_reachability,
)
from stratosphere.models import AccountIdentity, AgentIdentity, Provider, VerificationState
from stratosphere.onboarding import load_onboarding_state, save_onboarding_state
from stratosphere.registry import Registry


def test_ux_010_alias_resolution_and_ambiguity_rejection(tmp_path):
    reg = Registry(db_path=tmp_path / "ux_alias.db")
    acc1 = AccountIdentity(
        account_id="acc-muse-1",
        provider=Provider.META_MUSE,
        alias="muse",
        enrolled_at=datetime.now(timezone.utc),
        verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
    )
    ag1 = AgentIdentity(agent_id="ag-muse-1", provider=Provider.META_MUSE, account_id="acc-muse-1", display_name="Muse")
    reg.upsert_account(acc1)
    reg.upsert_agent(ag1)

    # Resolves unambiguously by alias, canonical key, or internal ID
    assert resolve_account_target(reg, "muse").account_id == "acc-muse-1"
    assert resolve_account_target(reg, "MUSE").account_id == "acc-muse-1"
    assert resolve_account_target(reg, "acc-muse-1").account_id == "acc-muse-1"
    assert resolve_agent_target(reg, "muse").agent_id == "ag-muse-1"
    assert resolve_agent_target(reg, "ag-muse-1").agent_id == "ag-muse-1"

    # Unknown target raises TargetNotFoundError
    with pytest.raises(TargetNotFoundError):
        resolve_agent_target(reg, "nonexistent")

    # Duplicate alias raises AmbiguousTargetError instead of silently picking the first match!
    acc2 = AccountIdentity(
        account_id="acc-poke-dup",
        provider=Provider.POKE,
        alias="shared-alias",
        enrolled_at=datetime.now(timezone.utc),
    )
    acc3 = AccountIdentity(
        account_id="acc-spark-dup",
        provider=Provider.GEMINI_SPARK,
        alias="shared-alias",
        enrolled_at=datetime.now(timezone.utc),
    )
    reg.upsert_account(acc2)
    reg.upsert_account(acc3)
    with pytest.raises(AmbiguousTargetError):
        resolve_account_target(reg, "shared-alias")
    reg.close()


def test_ux_002_readiness_states_and_interrupted_onboarding_resume(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    reg = Registry(db_path=tmp_path / "ux_state.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    # Initial states: Fasho is Blocked, Dots without configs are Not installed
    rows = inspect_all_connections(reg, creds, state_root=state_root)
    by_key = {r.key: r for r in rows}
    assert by_key["fasho"].state == "Blocked"
    assert by_key["dot-personal"].state == "Not installed"

    # Enroll Muse with complete qualification receipt -> Live qualified
    acc = AccountIdentity(
        account_id="acc-m1",
        provider=Provider.META_MUSE,
        alias="muse",
        enrolled_at=datetime.now(timezone.utc),
        verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
    )
    reg.upsert_account(
        acc,
        verification_evidence={
            "challenge_verified": True,
            "qualification_receipt": {
                "qualified": True,
                "challenge_passed": True,
                "followup_passed": True,
                "health_connected": True,
            },
        },
    )
    reg.upsert_agent(AgentIdentity(agent_id="ag-m1", provider=Provider.META_MUSE, account_id="acc-m1", display_name="Muse"))

    rows2 = inspect_all_connections(reg, creds, state_root=state_root)
    assert {r.key: r.state for r in rows2}["muse"] == "Live qualified"

    # Interrupted onboarding persistence & resume
    save_onboarding_state({"last_target": "poke", "last_step": "auth"}, state_root)
    assert load_onboarding_state(state_root)["last_target"] == "poke"
    reg.close()


def test_ux_005_ingress_four_hostnames_atomic_update_and_verification(tmp_path):
    state_root = tmp_path / "state"
    for inst, port in [("dot-personal", 8771), ("dot-business-1", 8772), ("dot-business-2", 8773)]:
        d = state_root / "dots-bridges" / inst
        d.mkdir(parents=True)
        (d / "bridge.toml").write_text(
            f'public_base_url = "http://127.0.0.1:{port}"\nport = {port}\napi_key = "k-{inst}"\nowner_key = "o-{inst}"\n',
            encoding="utf-8",
        )

    # Path-prefixed or duplicate hostnames rejected
    with pytest.raises(ValueError):
        validate_four_hostnames("cb.example.com/path", "p.example.com", "b1.example.com", "b2.example.com")
    with pytest.raises(ValueError):
        validate_four_hostnames("same.example.com", "same.example.com", "b1.example.com", "b2.example.com")

    applied = apply_ingress_config(
        "stratosphere.example.test",
        "dot-personal.example.test",
        "dot-business-1.example.test",
        "dot-business-2.example.test",
        state_root=state_root,
        reload_services=False,
    )
    assert len(applied["updated_bridges"]) == 3
    env = read_service_env(state_root)
    assert env["STRATOSPHERE_INGRESS_HOST"] == "stratosphere.example.test"
    assert env["STRATOSPHERE_DOT_PERSONAL_HOST"] == "dot-personal.example.test"
    assert 'public_base_url = "https://dot-personal.example.test"' in (state_root / "dots-bridges" / "dot-personal" / "bridge.toml").read_text()
    assert (state_root / "cloudflared-ingress.example.yml").is_file()

    # Verify external reachability & 403 blocking
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/.well-known/oauth-protected-resource":
            return httpx.Response(200, json={"authorization_servers": ["https://stratosphere.example.test"]})
        if req.url.path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json={"issuer": f"https://{req.url.host}"})
        if req.url.path == "/.well-known/oauth-protected-resource/mcp":
            return httpx.Response(200, json={"resource": f"https://{req.url.host}/mcp"})
        return httpx.Response(403, json={"error": "route_or_host_not_allowed_on_public_ingress"})

    ver = verify_ingress_reachability(applied["hosts"], transport=httpx.MockTransport(handler))
    assert ver["verified"] is True


def test_ux_006_dots_multiple_subscriptions_and_reuse(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    d = state_root / "dots-bridges" / "dot-personal"
    d.mkdir(parents=True)
    (d / "bridge.toml").write_text('port = 18771\napi_key = "secret-k"\n', encoding="utf-8")
    (state_root / "trusted_bridges.json").write_text(
        json.dumps({"dot-personal": {"bridge_url": "http://127.0.0.1:18771", "api_key": "secret-k"}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("STRATOSPHERE_TRUSTED_BRIDGES_FILE", str(state_root / "trusted_bridges.json"))

    reg = Registry(db_path=tmp_path / "dots.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "s1", "channel": "default"}, {"id": "s2", "channel": "work"}]})
        if req.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(404)

    # Without explicit subscription_id, multiple_subscriptions is returned cleanly
    multi = asyncio.run(enroll_dot_from_bridge(reg, creds, "dot-personal", state_root=state_root, transport=httpx.MockTransport(handler)))
    assert multi["ok"] is False
    assert multi["error_code"] == "multiple_subscriptions"
    assert multi["subscriptions"] == ["s1", "s2"]

    # Selecting s2 enrolls once; repeating reuses the existing enrollment without duplicating
    orig_async = httpx.AsyncClient
    monkeypatch.setattr(
        "stratosphere.adapters.openai_dots.httpx.AsyncClient",
        lambda *a, **kw: orig_async(base_url=kw.get("base_url", "http://127.0.0.1:18771"), transport=httpx.MockTransport(handler)),
    )
    ok1 = asyncio.run(enroll_dot_from_bridge(reg, creds, "dot-personal", subscription_id="s2", state_root=state_root, transport=httpx.MockTransport(handler)))
    assert ok1["ok"] is True and ok1["reused"] is False and ok1["channel"] == "work"

    ok2 = asyncio.run(enroll_dot_from_bridge(reg, creds, "dot-personal", subscription_id="s2", state_root=state_root, transport=httpx.MockTransport(handler)))
    assert ok2["ok"] is True and ok2["reused"] is True and ok2["account_id"] == ok1["account_id"]
    assert len(reg.list_accounts(Provider.OPENAI_DOTS)) == 1
    reg.close()


def test_ux_008_shared_beeper_token_chat_filter_and_sender_discovery(tmp_path):
    creds = CredentialStore(store_dir=tmp_path / "sec_b")
    save_shared_beeper_token(creds, "shared-beeper-tok-1")
    assert get_shared_beeper_token(creds) == "shared-beeper-tok-1"

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/chats":
            return httpx.Response(
                200,
                json={
                    "items": [
                        {"id": "c-rcs", "title": "Hark", "network": "Google Messages"},
                        {"id": "c-imsg", "title": "Instinct", "network": "iMessage"},
                        {"id": "c-slack", "title": "Work", "network": "Slack"},
                    ]
                },
            )
        if req.url.path == "/v1/chats/c-rcs":
            return httpx.Response(
                200,
                json={
                    "id": "c-rcs",
                    "participants": [
                        {"id": "@me:beeper", "isSelf": True, "fullName": "Me"},
                        {"id": "@hark:gmsg", "isSelf": False, "fullName": "Hark Agent"},
                    ],
                },
            )
        if req.url.path == "/v1/chats/c-rcs/messages":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    hark_chats = list_beeper_chats("shared-beeper-tok-1", provider=Provider.HARK, transport=transport)
    assert [c["id"] for c in hark_chats] == ["c-rcs"]

    instinct_chats = list_beeper_chats("shared-beeper-tok-1", provider=Provider.INSTINCT, transport=transport)
    assert [c["id"] for c in instinct_chats] == ["c-rcs", "c-imsg"]

    senders = discover_beeper_sender_candidates("shared-beeper-tok-1", "c-rcs", transport=transport)
    assert len(senders) == 1 and senders[0]["sender_id"] == "@hark:gmsg"


def test_ux_011_012_status_no_args_doctor_fix_and_chat_indeterminate(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    db_path = tmp_path / "ux_cli.db"
    sec_dir = tmp_path / "ux_sec"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))

    runner = CliRunner()
    # 1. `stratosphere status` with NO target summarizes all 8 connections + Fasho
    st = runner.invoke(cli_app, ["status", "--json"])
    assert st.exit_code == 0, st.stdout
    st_data = json.loads(st.stdout)
    assert st_data["total"] == 8 and st_data["qualified"] == 0
    assert any(c["key"] == "fasho" and c["state"] == "Blocked" for c in st_data["connections"])

    # 2. `stratosphere doctor --fix --json` safely creates private state dir without altering accounts/routes
    doc = runner.invoke(cli_app, ["doctor", "--fix", "--json"])
    assert doc.exit_code == 0, doc.stdout
    doc_data = json.loads(doc.stdout)
    assert "ensured_private_state_dir" in doc_data["repairs_applied"]
    assert state_root.is_dir()

    # 3. `stratosphere chat <alias>` displays indeterminate outcomes without auto-resending
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    reg.upsert_account(
        AccountIdentity(
            account_id="acc-h1",
            provider=Provider.HARK,
            alias="hark",
            credential_ref="hark:acc-h1",
            enrolled_at=datetime.now(timezone.utc),
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
        )
    )
    reg.upsert_agent(AgentIdentity(agent_id="ag-h1", provider=Provider.HARK, account_id="acc-h1", display_name="Hark"))
    creds.put("hark:acc-h1", {"beeper_token": "tok", "chat_id": "c1", "expected_sender_id": "@hark:rcs", "beeper_url": "http://127.0.0.1:1"})
    reg.close()

    chat_res = runner.invoke(cli_app, ["chat", "hark", "--timeout", "1"], input="hello\n/quit\n")
    assert chat_res.exit_code == 0, chat_res.stdout
    assert "Connected to hark" in chat_res.stdout
    # Unreachable loopback fails closed (rejected/indeterminate) and does not crash or loop
    assert "[rejected:" in chat_res.stdout or "[indeterminate]" in chat_res.stdout
