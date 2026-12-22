import base64
import json
import time

import httpx
import pytest

from stratosphere.adapters.openai_dots import DotsAdapter, NativeDotsTransport
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    disconnect_account,
    inspect_connection_state,
    verify_poke_public_callback,
)
from stratosphere.models import (
    AuthRequest,
    NativeOperationRequest,
    OperationStatus,
    Provider,
    SendRequest,
)
from stratosphere.onboarding import setup_dot
from stratosphere.registry import Registry


def _make_jwt(account_id: str, user_id: str, email: str = "owner@example.com", *, exp_offset: int = 3600) -> str:
    hdr = base64.urlsafe_b64encode(json.dumps({"alg": "RS256", "typ": "JWT"}).encode()).decode().rstrip("=")
    now = int(time.time())
    payload = {
        "iat": now,
        "exp": now + exp_offset,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": account_id,
            "chatgpt_user_id": user_id,
            "chatgpt_account_user_id": f"{user_id}__{account_id}",
        },
        "https://api.openai.com/profile": {"email": email},
    }
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip("=")
    return f"{hdr}.{body}.sig"


def _make_chatgpt_mock(accounts_cfg: dict[str, dict]):
    """In-memory multi-account mock of ChatGPT native Dots endpoints."""
    rooms_messages: dict[str, list[dict]] = {cfg["room_id"]: [] for cfg in accounts_cfg.values()}
    refresh_calls: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        acct_hdr = req.headers.get("chatgpt-account-id") or ""

        if path == "/api/auth/session":
            cookie = req.headers.get("cookie") or ""
            refresh_calls.append(cookie)
            if "expired-session" in cookie:
                return httpx.Response(401, json={"detail": "session expired"})
            if "drift-session" in cookie:
                new_at = _make_jwt("acct-DIFFERENT", "user-DIFFERENT")
                return httpx.Response(200, json={"accessToken": new_at, "sessionToken": "sess-drift-new"})
            # Normal renewal for acct-p1
            new_at = _make_jwt("acct-p1", "user-p1", "p1@example.com", exp_offset=7200)
            return httpx.Response(200, json={"accessToken": new_at, "sessionToken": "sess-p1-renewed"})

        cfg = accounts_cfg.get(acct_hdr)
        if not cfg:
            return httpx.Response(401, json={"detail": "unauthorized"})

        if path == "/backend-api/tbo/primary":
            return httpx.Response(
                200,
                json={
                    "selection": {
                        "thread_id": cfg["thread_id"],
                        "aeon_id": cfg["aeon_id"],
                        "messaging_room_id": cfg["room_id"],
                        "available": True,
                    }
                },
            )
        if path == f"/backend-api/tbo/by-thread/{cfg['thread_id']}":
            return httpx.Response(
                200,
                json={
                    "status": "active",
                    "id": cfg["aeon_id"],
                    "display_name": cfg["display_name"],
                    "messaging_room_id": cfg["room_id"],
                    "active_root_thread_id": cfg["thread_id"],
                },
            )
        if path == f"/backend-api/messaging/rooms/{cfg['room_id']}":
            return httpx.Response(
                200,
                json={
                    "type": "DM",
                    "app_source": "chatgpt:messaging",
                    "id": cfg["room_id"],
                    "aeon_id": cfg["aeon_id"],
                    "members": [
                        {"account_user_id": cfg["dot_member_id"], "aeon_id": cfg["aeon_id"], "name": cfg["display_name"]},
                        {"account_user_id": cfg["human_member_id"], "aeon_id": "", "name": "Owner"},
                    ],
                },
            )
        if path == f"/backend-api/messaging/rooms/{cfg['room_id']}/messages":
            if req.method == "POST":
                body = json.loads(req.content.decode("utf-8"))
                req_id = body["request_id"]
                text = body["content"]["text"]
                msg_id = f"msg-{len(rooms_messages[cfg['room_id']]) + 1}"
                sent_msg = {
                    "id": msg_id,
                    "created_at": "2026-12-08T12:00:01Z",
                    "account_user_id": cfg["human_member_id"],
                    "request_id": req_id,
                    "content": {"text": text},
                }
                reply_msg = {
                    "id": f"{msg_id}-reply",
                    "created_at": "2026-12-08T12:00:02Z",
                    "account_user_id": cfg["dot_member_id"],
                    "reply_to": {"message_id": msg_id},
                    "content": {"text": f"[{cfg['display_name']}] ack: {text}"},
                }
                rooms_messages[cfg["room_id"]].extend([sent_msg, reply_msg])
                return httpx.Response(200, json=sent_msg)
            return httpx.Response(200, json={"items": list(rooms_messages[cfg["room_id"]])})

        return httpx.Response(404)

    return httpx.MockTransport(handler), refresh_calls


@pytest.mark.asyncio
async def test_native_dots_three_accounts_send_reply_history_renewal_and_drift(tmp_path):
    accounts_cfg = {
        "acct-p1": {
            "thread_id": "thr-p1",
            "aeon_id": "aeon-p1",
            "room_id": "room-p1",
            "display_name": "Personal Dot",
            "dot_member_id": "dot-mem-p1",
            "human_member_id": "user-p1__acct-p1",
        },
        "acct-b1": {
            "thread_id": "thr-b1",
            "aeon_id": "aeon-b1",
            "room_id": "room-b1",
            "display_name": "Business 1 Dot",
            "dot_member_id": "dot-mem-b1",
            "human_member_id": "user-b1__acct-b1",
        },
        "acct-b2": {
            "thread_id": "thr-b2",
            "aeon_id": "aeon-b2",
            "room_id": "room-b2",
            "display_name": "Business 2 Dot",
            "dot_member_id": "dot-mem-b2",
            "human_member_id": "user-b2__acct-b2",
        },
    }
    mock_transport, refresh_calls = _make_chatgpt_mock(accounts_cfg)

    reg = Registry(db_path=tmp_path / "native.db")
    creds = CredentialStore(store_dir=tmp_path / "native_sec")
    adapter = DotsAdapter(reg, creds, http_transport_factory=lambda _u: mock_transport)

    # 1. Enroll 3 independent Dots accounts with zero public ingress
    enrolled_ids = {}
    for alias, acct, user in (
        ("dot-personal", "acct-p1", "user-p1"),
        ("dot-business-1", "acct-b1", "user-b1"),
        ("dot-business-2", "acct-b2", "user-b2"),
    ):
        res = await adapter.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias=alias,
                credentials={
                    "transport_mode": "native",
                    "access_token": _make_jwt(acct, user),
                    "session_token": f"sess-{acct}",
                },
            )
        )
        assert res.success is True and res.verified is True and res.account_id is not None
        enrolled_ids[alias] = res.account_id

    # 2. Duplicate binding of an already-enrolled ChatGPT account/room MUST fail closed
    dup = await adapter.authenticate(
        AuthRequest(
            provider=Provider.OPENAI_DOTS,
            alias="dot-personal-dup",
            credentials={
                "transport_mode": "native",
                "access_token": _make_jwt("acct-p1", "user-p1"),
                "session_token": "sess-acct-p1",
            },
        )
    )
    assert dup.success is False and dup.error_code == "duplicate_binding"

    # 3. Verify credentials are NOT stored in plaintext on disk
    for f in (tmp_path / "native_sec").glob("*"):
        if f.is_file():
            assert "sess-acct-p1" not in f.read_bytes().decode("latin1")

    # 4. Send message + receive correlated reply + read native conversation history
    p1_agents = await adapter.discover_agents(enrolled_ids["dot-personal"])
    p1_agent = p1_agents[0].agent_id
    receipt = await adapter.send(SendRequest(agent_id=p1_agent, content="hello native dot", wait=True, timeout_s=10))
    assert receipt.status == OperationStatus.RESPONSE_RECEIVED.value
    assert receipt.reply == "[Personal Dot] ack: hello native dot"

    hist = await adapter.invoke_native(NativeOperationRequest(agent_id=p1_agent, operation="list_history", params={"limit": 10}))
    assert hist.success is True
    assert len(hist.data["messages"]) == 2

    # 5. Proactive session renewal persists renewed tokens to CredentialStore
    p1_acc = reg.get_account(enrolled_ids["dot-personal"])
    stored = creds.get(p1_acc.credential_ref)
    stored["access_token"] = _make_jwt("acct-p1", "user-p1", exp_offset=60)  # < 300s triggers renewal
    creds.put(p1_acc.credential_ref, stored)
    vres = await adapter.verify_account(enrolled_ids["dot-personal"], run_challenge=False)
    assert vres.verified is True
    assert len(refresh_calls) >= 1
    assert creds.get(p1_acc.credential_ref)["session_token"] == "sess-p1-renewed"

    # 6. Renewal identity drift MUST fail closed and mark account REVOKED
    stored["access_token"] = _make_jwt("acct-p1", "user-p1", exp_offset=60)
    stored["session_token"] = "drift-session"
    creds.put(p1_acc.credential_ref, stored)
    vres_drift = await adapter.verify_account(enrolled_ids["dot-personal"], run_challenge=False)
    assert vres_drift.verified is False
    assert vres_drift.error_code == "session_identity_drift"
    assert vres_drift.verification_status == "revoked"

    # 7. Local disconnect explicitly distinguishes local removal vs remote revocation
    disc = disconnect_account(reg, creds, enrolled_ids["dot-personal"])
    assert disc["disconnected_local"] is True
    assert disc["transport_mode"] == "native"
    assert disc["remote_revocation_verified"] is False
    assert "chatgpt.com" in disc["note"]
    reg.close()


def test_native_dots_onboarding_readiness_and_poke_jsonrpc_validation(tmp_path, monkeypatch):
    state_root = tmp_path / "r5_onb"
    state_root.mkdir()
    for inst in ("dot-personal", "dot-business-1", "dot-business-2"):
        p = state_root / "dots-bridges" / inst / "bridge.toml"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("# installed\n", encoding="utf-8")
    reg = Registry(db_path=tmp_path / "r5_onb.db")
    creds = CredentialStore(store_dir=tmp_path / "r5_onb_sec")

    # Dots are immediately ready for authentication via native transport without public ingress
    assert inspect_connection_state(reg, creds, "dot-personal", state_root=state_root).state == "Awaiting authentication"
    assert inspect_connection_state(reg, creds, "dot-business-1", state_root=state_root).state == "Awaiting authentication"
    assert inspect_connection_state(reg, creds, "dot-business-2", state_root=state_root).state == "Awaiting authentication"

    # Declining native disclosure in setup_dot stops cleanly without requesting tokens
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: False)
    res_declined = setup_dot(reg, creds, "dot-personal", state_root=state_root, transport_mode="native")
    assert res_declined.outcome == "awaiting_user"
    assert res_declined.pending_step == "native_disclosure"
    reg.close()

    # Poke JSON-RPC validation rejects HTTP 200 with invalid JSON-RPC payload or missing tools list
    def bad_jsonrpc_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/v1/callbacks/poke/acc-p1/mcp"):
            if req.headers.get("authorization") == "Bearer tok-secret":
                payload = json.loads(req.content.decode("utf-8"))
                if payload.get("method") == "tools/list":
                    return httpx.Response(200, json={"jsonrpc": "2.0", "id": payload["id"], "result": {"not_tools": []}})
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": payload["id"], "result": {"protocolVersion": "2024-11-05", "serverInfo": {"name": "x"}}})
            return httpx.Response(401)
        return httpx.Response(403)

    vr = verify_poke_public_callback(
        "https://relay.example.com/r/pub-poke-1",
        account_id="acc-p1",
        callback_token="tok-secret",
        transport=httpx.MockTransport(bad_jsonrpc_handler),
    )
    assert vr["verified"] is False
    tools_chk = [c for c in vr["checks"] if c["label"] == "poke_auth_mcp_tools_list"][0]
    assert tools_chk["ok"] is False and tools_chk["detail"] == "invalid_tools_list_result"


def test_dot_oauth_resolves_ingress_inline_and_continues_and_preserves_resume_state(tmp_path, monkeypatch):
    from stratosphere.onboarding import load_onboarding_state

    state_root = tmp_path / "dot_inline"
    state_root.mkdir()
    bridge_cfg = state_root / "dots-bridges" / "dot-personal" / "bridge.toml"
    bridge_cfg.parent.mkdir(parents=True, exist_ok=True)
    bridge_cfg.write_text(
        'public_base_url = "https://placeholder.invalid"\n'
        'client_id = "dots-bridge"\n'
        'owner_key = "0123456789abcdef0123456789abcdef"\n'
        'api_key = "k"\n'
        'port = 8771\n',
        encoding="utf-8",
    )
    reg = Registry(db_path=tmp_path / "dot_inline.db")
    creds = CredentialStore(store_dir=tmp_path / "dot_inline_sec")

    # 1a. Wildcard Ocliv available, blank redirect_uri -> auto-configures stable RFC 9207 callback with ZERO redirect prompts!
    monkeypatch.setattr(
        "stratosphere.onboarding.discover_ingress_options",
        lambda _r: {"ocliv": {"installed": True, "observed_edge_mode": "wildcard", "relay": "https://relay.example"}},
    )
    monkeypatch.setattr(
        "stratosphere.onboarding.configure_ocliv_ingress",
        lambda roles, state_root: {"ok": True, "hosts": {"dot-personal": "dot-personal.relay.example"}},
    )
    monkeypatch.setattr("stratosphere.onboarding.list_dots_subscriptions", lambda *a, **kw: [])
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)
    reloaded_svcs: list[str] = []
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda svcs: (reloaded_svcs.extend(svcs) or {s: "restarted" for s in svcs}))
    monkeypatch.setattr("stratosphere.enrollment.verify_dots_bridge_oauth_client", lambda *a, **kw: {"ok": True, "rfc9207_iss_supported": True})
    monkeypatch.setattr("stratosphere.onboarding.verify_dots_bridge_oauth_client", lambda *a, **kw: {"ok": True, "rfc9207_iss_supported": True})
    monkeypatch.setattr("stratosphere.onboarding.has_dots_bridge_oauth_grant", lambda *a, **kw: False)
    # Confirm Ocliv provision (True), decline custom callback override (False), decline reveal owner key (False), decline 60s OAuth poll (False)
    confirms_a = iter([True, False, False, False])
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: next(confirms_a))

    res = setup_dot(reg, creds, "dot-personal", state_root=state_root, transport_mode="oauth")
    assert res.outcome == "awaiting_user"
    assert res.pending_step == "dot_oauth_consent"
    assert "ocliv_dot_ingress_configured" in res.completed_steps
    assert "redirect_uri_saved" in res.completed_steps
    assert "oauth_client_verified" in res.completed_steps
    assert reloaded_svcs == ["stratosphere-dot-personal.service"]

    # 1b. Once OAuth grant exists -> advances directly to dot_subscription!
    monkeypatch.setattr("stratosphere.onboarding.has_dots_bridge_oauth_grant", lambda *a, **kw: True)
    confirms_b = iter([True, False])
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: next(confirms_b))
    res_b = setup_dot(reg, creds, "dot-personal", state_root=state_root, transport_mode="oauth")
    assert res_b.outcome == "awaiting_user"
    assert res_b.pending_step == "dot_subscription"
    assert "oauth_authorized" in res_b.completed_steps

    # 2. Single-host Ocliv -> cancel preserves transport_mode="oauth" in onboarding state for --resume
    state_sh = tmp_path / "dot_sh"
    state_sh.mkdir()
    sh_cfg = state_sh / "dots-bridges" / "dot-personal" / "bridge.toml"
    sh_cfg.parent.mkdir(parents=True, exist_ok=True)
    sh_cfg.write_text(bridge_cfg.read_text(encoding="utf-8"), encoding="utf-8")
    monkeypatch.setattr(
        "stratosphere.onboarding.discover_ingress_options",
        lambda _r: {"ocliv": {"installed": True, "observed_edge_mode": "single-host", "relay": "https://relay.example.com"}},
    )
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: False)
    res_sh = setup_dot(reg, creds, "dot-personal", state_root=state_sh, transport_mode="oauth")
    assert res_sh.outcome == "awaiting_user"
    st = load_onboarding_state(state_sh)
    assert st["last_target"] == "dot-personal"
    assert st["providers"]["dot-personal"]["transport_mode"] == "oauth"
    reg.close()

