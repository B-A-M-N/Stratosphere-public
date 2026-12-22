"""Round 15 operational and security audit regression suite (STS-R15-001 through STS-R15-019)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import sqlite3
import subprocess
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from starlette.testclient import TestClient

from stratosphere.adapters.gemini_spark import (
    create_spark_publication_app,
    register_spark_oauth_client,
    render_spark_consent_page,
    submit_spark_consent,
)
from stratosphere.adapters.openai_dots import (
    DefinitiveTransportError,
    IndeterminateTransportError,
    NativeDotsTransport,
)
from stratosphere.credentials import CredentialGenerationConflictError, CredentialStore
from stratosphere.enrollment import (
    _ensure_local_probe_env,
    _rollback_ocliv_publications,
    _validate_ocliv_publication_metadata,
    cleanup_legacy_dots_probe_grants,
    configure_ocliv_upstream_oauth_publication,
    disconnect_account,
    load_ocliv_provisioning_records,
    load_ocliv_publications,
    load_port_reservations,
    provision_spark_approval_code,
    release_spark_publication_port,
    reserve_spark_publication_port,
    revalidate_dots_oauth_ingress,
    run_qualification_sequence,
    save_ocliv_publications,
    write_service_env_atomic,
)
from stratosphere.ingress_proxy import (
    IngressConfigError,
    build_multi_listener_specs,
    create_provisional_spark_bootstrap_app,
    create_publication_ingress_app,
)
from stratosphere.models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    Message,
    MessagePage,
    OperationStatus,
    Provider,
    SendReceipt,
    VerificationState,
    VerifyResult,
)
from stratosphere.registry import Registry


def _pkce_pair() -> tuple[str, str]:
    verifier = "v" * 48
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


def _make_jwt(acct: str, user: str, *, exp_offset: int = 3600) -> str:
    hdr = base64.urlsafe_b64encode(json.dumps({"alg": "RS256", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    now = int(time.time())
    payload = {
        "iat": now,
        "exp": now + exp_offset,
        "https://api.openai.com/auth": {
            "chatgpt_account_id": acct,
            "chatgpt_user_id": user,
        },
        "https://api.openai.com/profile": {"email": f"{user}@example.com"},
    }
    body = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    return f"{hdr}.{body}.sig"


# --- STS-R15-002: Local-only, discovery-only Ocliv probe & legacy SQLite grant cleanup ---

def test_r15_002_local_probe_no_synthetic_fabrication_and_unbound_handoff(tmp_path):
    """STS-R16-002: Never fabricate synthetic tools/list; enforce real upstream auth or exact UnboundHandoff 503."""
    def _upstream_401(req: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": "unauthorized"}, headers={"WWW-Authenticate": 'Bearer realm="mcp"'})

    app = create_publication_ingress_app(
        "http://127.0.0.1:8771",
        role="dot-personal",
        state_root=tmp_path,
        http_transport_factory=lambda _u: httpx.MockTransport(_upstream_401),
    )
    client = TestClient(app, base_url="http://127.0.0.1:8781")

    # Missing and invalid bearer MUST forward to real upstream and return 401
    r_missing = client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert r_missing.status_code == 401
    r_invalid = client.post(
        "/mcp",
        headers={"Authorization": "Bearer wrong-token"},
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
    )
    assert r_invalid.status_code == 401

    # Private routes remain denied with 403
    assert client.get("/api/v1/events").status_code == 403


def test_r15_002_cleanup_legacy_probe_grants_preserves_user_grants(tmp_path):
    db_path = tmp_path / "dots-bridges" / "dot-personal" / "data" / "bridge.sqlite3"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    legacy_env = tmp_path / "ocliv-probe-dot-personal.env"
    legacy_env.write_text("OCLIV_UPSTREAM_MCP_TOKEN=old\n", encoding="utf-8")

    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            """CREATE TABLE oauth_grants (
                grant_id TEXT PRIMARY KEY, client_id TEXT, scopes TEXT, resource TEXT,
                subject TEXT, access_hash TEXT, refresh_hash TEXT,
                access_expires_at INTEGER, refresh_expires_at INTEGER
            )"""
        )
        conn.execute(
            "INSERT INTO oauth_grants VALUES ('stratosphere-ocliv-probe','dots-bridge','events:read','https://x/mcp','owner','h1','r1',999,999)"
        )
        conn.execute(
            "INSERT INTO oauth_grants VALUES ('real-user-grant','dots-bridge','events:read messages:reply','https://x/mcp','owner','h2','r2',999,999)"
        )
        conn.commit()

    res = cleanup_legacy_dots_probe_grants(tmp_path, instances=("dot-personal",))
    assert res["removed_grants"] == {"dot-personal": 1}
    assert not legacy_env.exists()

    with sqlite3.connect(str(db_path)) as conn:
        rows = [r[0] for r in conn.execute("SELECT grant_id FROM oauth_grants").fetchall()]
    assert rows == ["real-user-grant"]


# --- STS-R15-004: Spark provisional bootstrap fail-closed listener ---

def test_r15_004_spark_provisional_bootstrap_listener_fails_closed(tmp_path):
    port = reserve_spark_publication_port("spark:alpha", account_id="acc-alpha", state_root=tmp_path, check_os_socket=False)
    assert port == 8784
    specs = build_multi_listener_specs(state_root=tmp_path)
    matching = [(p, app, lbl) for p, app, lbl in specs if p == port]
    assert len(matching) == 1
    assert matching[0][2] == "spark:alpha:bootstrap"

    boot_app = create_provisional_spark_bootstrap_app("spark:alpha", "acc-alpha", state_root=tmp_path)
    client = TestClient(boot_app, base_url=f"http://127.0.0.1:{port}")

    # OAuth discovery, token, and /mcp endpoints MUST emit Ocliv's exact UnboundHandoff 503 before binding
    for method, path in (
        ("GET", "/.well-known/oauth-authorization-server"),
        ("GET", "/.well-known/oauth-protected-resource/mcp"),
        ("POST", "/oauth/token"),
        ("POST", "/mcp"),
    ):
        r = client.request(method, path)
        assert r.status_code == 503
        assert "resource not configured" in r.text.lower()

    # Unrelated paths fail closed with 403
    assert client.get("/v1/accounts").status_code == 403


# --- STS-R15-005: Cross-publication Spark OAuth isolation on real dedicated ASGI endpoints ---

def test_r15_005_cross_publication_spark_oauth_isolation(tmp_path):
    reg = Registry(db_path=tmp_path / "strato.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    for acc_id, alias in (("acc-a", "spark-a"), ("acc-b", "spark-b")):
        creds.put(f"spark:{acc_id}", {"connected_app_label": alias})
        reg.upsert_account(
            AccountIdentity(
                account_id=acc_id,
                provider=Provider.GEMINI_SPARK,
                alias=alias,
                credential_ref=f"spark:{acc_id}",
            )
        )
    code_a = provision_spark_approval_code(reg, creds, "acc-a", state_root=tmp_path)["oauth_approval_code"]
    _code_b = provision_spark_approval_code(reg, creds, "acc-b", state_root=tmp_path)["oauth_approval_code"]

    base_a = "https://relay.example.org/r/pub-aaa"
    base_b = "https://relay.example.org/r/pub-bbb"
    app_a = create_spark_publication_app(reg, creds, "acc-a", public_base_url=base_a)
    app_b = create_spark_publication_app(reg, creds, "acc-b", public_base_url=base_b)
    client_a = TestClient(app_a)
    client_b = TestClient(app_b)

    # Register client and mint authorization code for Account A
    st, reg_data = register_spark_oauth_client(reg, {"client_name": "Gemini", "redirect_uris": ["https://gemini.google.com/cb"]})
    assert st == 201
    cid = reg_data["client_id"]
    verifier, challenge = _pkce_pair()

    st_c, _html, nonce_a = render_spark_consent_page(
        reg,
        public_base_url=base_a,
        client_id=cid,
        redirect_uri="https://gemini.google.com/cb",
        response_type="code",
        code_challenge=challenge,
        code_challenge_method="S256",
        state="st-a",
        resource=f"{base_a}/mcp",
        locked_account_id="acc-a",
    )
    assert st_c == 200
    st_s, sub_a = submit_spark_consent(
        reg,
        creds,
        public_base_url=base_a,
        consent_nonce=nonce_a,
        account_id="acc-a",
        approval_code=code_a,
        locked_account_id="acc-a",
    )
    assert st_s == 302
    auth_code_a = parse_qs(urlsplit(sub_a["location"]).query)["code"][0]

    # 1. Cross-publication auth code exchange on B's endpoint MUST fail WITHOUT consuming A's code!
    r_cross_code = client_b.post(
        "/oauth/token",
        data={
            "grant_type": "authorization_code",
            "code": auth_code_a,
            "client_id": cid,
            "redirect_uri": "https://gemini.google.com/cb",
            "code_verifier": verifier,
        },
    )
    assert r_cross_code.status_code == 400

    # Account A's code MUST still be intact and exchangeable on A's endpoint!
    r_ok_a = client_a.post(
        "/oauth/token",
        data={
            "grant_type": "authorization_code",
            "code": auth_code_a,
            "client_id": cid,
            "redirect_uri": "https://gemini.google.com/cb",
            "code_verifier": verifier,
        },
    )
    assert r_ok_a.status_code == 200
    tok_a = r_ok_a.json()
    at_a, rt_a = tok_a["access_token"], tok_a["refresh_token"]

    # 2. Cross-publication refresh on B's endpoint MUST fail WITHOUT rotating/revoking A's refresh token!
    r_cross_rt = client_b.post(
        "/oauth/token",
        data={"grant_type": "refresh_token", "refresh_token": rt_a, "client_id": cid},
    )
    assert r_cross_rt.status_code == 400

    # 3. Cross-publication revocation on B's endpoint MUST NOT revoke A's access token OR refresh token!
    assert client_b.post("/oauth/revoke", data={"token": at_a}).status_code == 200
    assert client_b.post("/oauth/revoke", data={"token": rt_a}).status_code == 200
    assert reg.get_active_oauth_access_token(at_a, time.time()) is not None

    # Account A's refresh token MUST still rotate cleanly on A's endpoint!
    r_rot_a = client_a.post(
        "/oauth/token",
        data={"grant_type": "refresh_token", "refresh_token": rt_a, "client_id": cid},
    )
    assert r_rot_a.status_code == 200
    new_rt_a = r_rot_a.json()["refresh_token"]

    # 4. After disconnecting Account A, its refresh token cannot mint new tokens
    disconnect_account(reg, creds, "acc-a", state_root=tmp_path)
    r_after_disc = client_a.post(
        "/oauth/token",
        data={"grant_type": "refresh_token", "refresh_token": new_rt_a, "client_id": cid},
    )
    assert r_after_disc.status_code == 400


# --- STS-R15-006: Authoritative unified publication metadata validation ---

def test_r15_006_authoritative_publication_validation():
    base_info = {
        "publication_id": "pub-real-1",
        "type": "mcp",
        "auth_profile": "upstream-oauth",
        "state": "SERVING",
        "health": "READY",
        "authenticated_key_id": "key-1",
        "local_url": "http://127.0.0.1:8781/mcp",
        "public_url": "https://relay.example.com/r/pub-real-1/mcp",
        "desired_config_generation": 1,
        "observed_config_generation": 1,
        "current_runtime_verified": True,
        "attachment_verified": True,
        "relay_state": "VERIFIED",
        "reconcile": {"phase": "VERIFIED"},
    }
    ok, code, _ = _validate_ocliv_publication_metadata(
        base_info,
        svc_name="stratosphere-dot-personal",
        proxy_port=8781,
        local_key_id="key-1",
        require_origin_only=False,
        expected_protocol="mcp",
        expected_auth_profile="upstream-oauth",
        require_runtime_verified=True,
    )
    assert ok and code == "ok"

    # Mismatched public_url /r/<id> vs publication_id MUST fail
    bad_url = {**base_info, "public_url": "https://relay.example.com/r/pub-other/mcp"}
    ok2, code2, _ = _validate_ocliv_publication_metadata(
        bad_url, svc_name="stratosphere-dot-personal", proxy_port=8781, local_key_id="key-1",
        require_origin_only=False, expected_protocol="mcp", expected_auth_profile="upstream-oauth",
    )
    assert not ok2 and code2 == "ocliv_public_url_publication_id_mismatch"

    # Unverified runtime generation MUST fail
    bad_gen = {**base_info, "current_runtime_verified": False, "observed_config_generation": 0}
    ok3, code3, _ = _validate_ocliv_publication_metadata(
        bad_gen, svc_name="stratosphere-dot-personal", proxy_port=8781, local_key_id="key-1",
        require_origin_only=False, expected_protocol="mcp", expected_auth_profile="upstream-oauth",
    )
    assert not ok3 and code3 == "ocliv_runtime_generation_unverified"

    # Wrong destination port MUST fail
    bad_port = {**base_info, "local_url": "http://127.0.0.1:9999/mcp"}
    ok4, code4, _ = _validate_ocliv_publication_metadata(
        bad_port, svc_name="stratosphere-dot-personal", proxy_port=8781, local_key_id="key-1",
        require_origin_only=False, expected_protocol="mcp", expected_auth_profile="upstream-oauth",
    )
    assert not ok4 and code4 == "ocliv_service_port_mismatch"


# --- STS-R15-007: Rollback records failed removal rather than silently discarding ---

def test_r15_007_rollback_records_failed_removal(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "stratosphere.enrollment._inspect_ocliv_service",
        lambda _b, _s: ("found", {"publication_id": "pub-xyz"}),
    )
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **kw: subprocess.CompletedProcess(a[0], 1, stdout="", stderr="relay unreachable"),
    )
    removed, unresolved = _rollback_ocliv_publications("/usr/bin/ocliv", [("stratosphere-spark-a", "pub-xyz")], state_root=tmp_path)
    assert removed == []
    assert len(unresolved) == 1
    assert unresolved[0]["reason"] == "ocliv_remove_failed_during_rollback"
    rec_file = tmp_path / "ocliv_reconciliation.json"
    assert rec_file.is_file()


# --- STS-R15-008: OS-checked transactional port reservation ---

def test_r15_008_port_reservation_skips_bound_socket(tmp_path):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    busy_port = sock.getsockname()[1]
    try:
        p1 = reserve_spark_publication_port("spark:one", account_id="a1", state_root=tmp_path, base_port=busy_port)
        assert p1 != busy_port
        p2 = reserve_spark_publication_port("spark:two", account_id="a2", state_root=tmp_path, base_port=busy_port)
        assert p2 != p1 and p2 != busy_port
        assert release_spark_publication_port("spark:one", state_root=tmp_path) is True
        assert "spark:one" not in load_port_reservations(tmp_path)
    finally:
        sock.close()


# --- STS-R15-009: Listener inventory fails explicitly on corrupt JSON and duplicate ports ---

def test_r15_009_listener_specs_reject_corrupt_json_and_duplicate_ports(tmp_path):
    (tmp_path / "ocliv_publications.json").write_text("{corrupt json", encoding="utf-8")
    with pytest.raises(IngressConfigError):
        build_multi_listener_specs(state_root=tmp_path)

    save_ocliv_publications(
        {
            "spark:a": {"auth_profile": "upstream-oauth", "account_id": "a1", "public_base_url": "https://x.example.org/r/pub1", "port": 8784},
            "spark:b": {"auth_profile": "upstream-oauth", "account_id": "a2", "public_base_url": "https://x.example.org/r/pub2", "port": 8784},
        },
        tmp_path,
    )
    with pytest.raises(IngressConfigError):
        build_multi_listener_specs(state_root=tmp_path)


# --- STS-R15-010: Dots OAuth ingress revalidation rejects unverified env var ---

def test_r15_010_revalidate_dots_oauth_ingress_rejects_broken_env(tmp_path):
    write_service_env_atomic({"STRATOSPHERE_DOT_PERSONAL_HOST": "https://broken.example.org/r/pub-1"}, state_root=tmp_path)
    fail_transport = httpx.MockTransport(lambda _req: httpx.Response(502, text="bad gateway"))
    res = revalidate_dots_oauth_ingress("dot-personal", state_root=tmp_path, verify_transport=fail_transport)
    assert res["qualified"] is False


# --- STS-R15-011 & STS-R15-013: Native Dots correlation, pagination, and POST 401 no-replay ---

@pytest.mark.asyncio
async def test_r15_011_native_dots_ambiguous_reply_classified_unconfirmed_and_pagination():
    tok = _make_jwt("acct-1", "user-1")

    def _handler(req: httpx.Request) -> httpx.Response:
        if req.url.path.endswith("/messages") and "before=m-page1-last" in str(req.url):
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "id": "m-old-sent",
                            "request_id": "req-old",
                            "account_user_id": "user-1",
                            "created_at": "2026-12-09T10:00:00Z",
                            "content": {"text": "old question"},
                        },
                        {
                            "id": "m-old-reply",
                            "account_user_id": "dot-mem-1",
                            "created_at": "2026-12-09T10:00:05Z",
                            "reply_to": {"message_id": "m-old-sent"},
                            "content": {"text": "verified old answer"},
                        },
                    ]
                },
            )
        # Page 1: 32 messages, including an ambiguous subsequent Dot message WITHOUT reply_to
        items = [
            {
                "id": "m-sent-1",
                "request_id": "req-1",
                "account_user_id": "user-1",
                "created_at": "2026-12-09T12:00:00Z",
                "content": {"text": "hello"},
            },
            {
                "id": "m-browser-user",
                "account_user_id": "user-1",
                "created_at": "2026-12-09T12:00:01Z",
                "content": {"text": "concurrent browser message"},
            },
            {
                "id": "m-dot-uncorrelated",
                "account_user_id": "dot-mem-1",
                "created_at": "2026-12-09T12:00:02Z",
                "content": {"text": "which message is this replying to?"},
            },
        ]
        for i in range(28):
            items.append({"id": f"m-pad-{i}", "account_user_id": "user-1", "created_at": "2026-12-09T11:00:00Z", "content": {"text": "x"}})
        items.append({"id": "m-page1-last", "account_user_id": "user-1", "created_at": "2026-12-09T10:30:00Z", "content": {"text": "last"}})
        return httpx.Response(200, json={"items": items})

    tr = NativeDotsTransport(
        tok,
        "sess-1",
        messaging_room_id="room-1",
        dot_aeon_id="aeon-1",
        dot_member_id="dot-mem-1",
        http_transport=httpx.MockTransport(_handler),
    )
    tr._room_verified = True

    # 1. Ambiguous timestamp-only reply MUST be classified as unconfirmed (NOT replied!)
    res_ambig = await tr.get_message("acc-1", "m-sent-1")
    assert res_ambig["reply_status"] == "unconfirmed"
    assert res_ambig["ambiguous"] is True
    assert res_ambig["reply"] is None

    # 2. Bounded pagination finds older request on page 2 and correlates direct reply_to!
    res_old = await tr.get_message("acc-1", "m-old-sent")
    assert res_old["reply_status"] == "replied"
    assert res_old["reply"] == "verified old answer"
    assert res_old["correlation_mode"] == "direct_reply_ref"


@pytest.mark.asyncio
async def test_r15_013_native_post_401_does_not_auto_replay():
    tok = _make_jwt("acct-1", "user-1")
    post_count = 0

    def _handler(req: httpx.Request) -> httpx.Response:
        nonlocal post_count
        if req.method == "POST":
            post_count += 1
            return httpx.Response(401, json={"detail": "unauthorized"})
        return httpx.Response(200, json={"accessToken": _make_jwt("acct-1", "user-1"), "sessionToken": "sess-2"})

    tr = NativeDotsTransport(
        tok,
        "sess-1",
        messaging_room_id="room-1",
        dot_aeon_id="aeon-1",
        dot_member_id="dot-mem-1",
        http_transport=httpx.MockTransport(_handler),
    )
    tr._room_verified = True

    with pytest.raises(IndeterminateTransportError) as exc:
        await tr.send("acc-1", "ag-1", "do not replay me")
    assert exc.value.code == "native_post_auth_retry_blocked"
    assert post_count == 1


# --- STS-R15-012 & STS-R15-018: CredentialStore CAS, disconnect non-resurrection, symlink rejection ---

def test_r15_012_018_credential_store_cas_and_symlink_safety(tmp_path):
    store = CredentialStore(store_dir=tmp_path / "sec")
    g1 = store.put("dot:1", {"access_token": "at1", "session_token": "st1"})
    val, g_read = store.get_with_generation("dot:1")
    assert val["access_token"] == "at1" and g_read == g1

    # Concurrent update bumps generation to g2
    g2 = store.put_if_generation("dot:1", {"access_token": "at2", "session_token": "st2"}, g1)
    assert g2 == g1 + 1

    # Stale CAS write with g1 MUST fail
    with pytest.raises(CredentialGenerationConflictError):
        store.put_if_generation("dot:1", {"access_token": "stale", "session_token": "stale"}, g1)

    # Delete bumps generation and prevents resurrection
    store.delete("dot:1")
    with pytest.raises(CredentialGenerationConflictError):
        store.put_if_generation("dot:1", {"access_token": "zombie", "session_token": "zombie"}, g2, require_existing=True)

    # Symlinked credentials.enc MUST be rejected
    sym_dir = tmp_path / "sym_sec"
    sym_dir.mkdir()
    os.chmod(sym_dir, 0o700)
    target = tmp_path / "other.enc"
    target.write_bytes(b"x")
    (sym_dir / "credentials.enc").symlink_to(target)
    sym_store = CredentialStore(store_dir=sym_dir)
    with pytest.raises(PermissionError):
        sym_store.get("any")


# --- STS-R15-014: Complete Spark disconnect lifecycle ---

def test_r15_014_spark_disconnect_removes_only_target_and_records_cleanup_failure(tmp_path, monkeypatch):
    reg = Registry(db_path=tmp_path / "s.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    for acc_id, alias, port, pub_id in (("acc-a", "a", 8784, "pub-a"), ("acc-b", "b", 8785, "pub-b")):
        creds.put(f"spark:{acc_id}", {"connected_app_label": alias})
        reg.upsert_account(AccountIdentity(account_id=acc_id, provider=Provider.GEMINI_SPARK, alias=alias, credential_ref=f"spark:{acc_id}"))
        reserve_spark_publication_port(f"spark:{alias}", account_id=acc_id, state_root=tmp_path, base_port=port, check_os_socket=False)

    save_ocliv_publications(
        {
            "spark:a": {"service_name": "stratosphere-spark-a", "publication_id": "pub-a", "account_id": "acc-a", "port": 8784, "auth_profile": "upstream-oauth", "public_base_url": "https://x/r/pub-a"},
            "spark:b": {"service_name": "stratosphere-spark-b", "publication_id": "pub-b", "account_id": "acc-b", "port": 8785, "auth_profile": "upstream-oauth", "public_base_url": "https://x/r/pub-b"},
        },
        tmp_path,
    )

    removed_calls: list[str] = []
    monkeypatch.setattr("shutil.which", lambda name: "/usr/bin/ocliv" if name == "ocliv" else None)
    monkeypatch.setattr("stratosphere.enrollment.discover_ingress_options", lambda _r: {"ocliv": {"key_id": "key-1"}})
    monkeypatch.setattr(
        "stratosphere.enrollment._inspect_ocliv_service",
        lambda _b, svc: ("found", {"publication_id": "pub-a" if svc.endswith("-a") else "pub-b", "authenticated_key_id": "key-1"}),
    )

    def _fake_run(cmd, **kw):
        if len(cmd) >= 3 and cmd[1] == "remove":
            removed_calls.append(cmd[2])
            return subprocess.CompletedProcess(cmd, 0, stdout="removed", stderr="")
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda svcs: {s: "ok" for s in svcs})

    res = disconnect_account(reg, creds, "acc-a", state_root=tmp_path)
    assert res["removed_publications"] == ["stratosphere-spark-a"]
    assert res["released_ports"] == ["spark:a"]
    assert res["unresolved_cleanup"] == []
    assert removed_calls == ["stratosphere-spark-a"]

    # Account B's publication and reservation MUST remain intact!
    pubs_after = load_ocliv_publications(tmp_path)
    assert "spark:a" not in pubs_after and "spark:b" in pubs_after
    assert "spark:b" in load_port_reservations(tmp_path)


# --- STS-R15-016: Single authoritative approval-code lifecycle ---

def test_r15_016_approval_code_never_restores_consumed_code(tmp_path):
    reg = Registry(db_path=tmp_path / "s.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:acc-1", {"connected_app_label": "s1"})
    reg.upsert_account(AccountIdentity(account_id="acc-1", provider=Provider.GEMINI_SPARK, alias="s1", credential_ref="spark:acc-1"))

    p1 = provision_spark_approval_code(reg, creds, "acc-1", state_root=tmp_path)
    old_code = p1["oauth_approval_code"]

    # Simulate consent consumption rotating the registry hash while CredentialStore still holds old_code (e.g. crash before creds.put)
    assert reg.consume_and_rotate_oauth_approval_code_atomic("acc-1", old_code, "post-consume-rotated") is True

    # Rerunning provision_spark_approval_code(rotate=False) MUST NOT restore old_code into registry!
    p2 = provision_spark_approval_code(reg, creds, "acc-1", rotate=False, state_root=tmp_path)
    assert p2["oauth_approval_code"] != old_code
    assert p2["rotated"] is True
    assert reg.consume_and_rotate_oauth_approval_code_atomic("acc-1", old_code, "should-fail") is False


# --- STS-R15-019: Qualification truthfulness & continuity ---

@pytest.mark.asyncio
async def test_r15_019_qualification_continuity_ignores_operator_prompt(tmp_path, monkeypatch):
    reg = Registry(db_path=tmp_path / "q.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    creds.put("spark:acc-q", {"connected_app_label": "sq"})
    reg.upsert_account(AccountIdentity(account_id="acc-q", provider=Provider.GEMINI_SPARK, alias="sq", credential_ref="spark:acc-q"))
    reg.upsert_agent(AgentIdentity(agent_id="ag-q", provider=Provider.GEMINI_SPARK, account_id="acc-q", display_name="Spark"))

    class _FakeAdapter:
        def __init__(self):
            self.ftok = ""

        async def verify_account(self, account_id, *, run_challenge=True, challenge_timeout_s=45):
            return VerifyResult(
                provider=Provider.GEMINI_SPARK,
                account_id=account_id,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                external_account_id="spark-alias-sq",
                challenge_request_id="req-ch",
                details={"challenge_token": "CHAL-123"},
            )

        async def send(self, req):
            self.ftok = req.correlation_id or ""
            return SendReceipt(
                local_request_id="req-fup",
                provider=Provider.GEMINI_SPARK,
                account_id="acc-q",
                agent_id="ag-q",
                status=OperationStatus.RESPONSE_RECEIVED.value,
                reply=f"ack {self.ftok}",
            )

        async def history(self, req):
            # Only operator's own prompt appears in history — NO agent-authored response!
            return MessagePage(
                messages=[
                    Message(
                        message_id="m1",
                        conversation_id="conv-1",
                        provider=Provider.GEMINI_SPARK,
                        account_id="acc-q",
                        agent_id="ag-q",
                        role="user",
                        content="Stratosphere verification check [CHAL-123]",
                    ),
                    Message(
                        message_id="m2",
                        conversation_id="conv-1",
                        provider=Provider.GEMINI_SPARK,
                        account_id="acc-q",
                        agent_id="ag-q",
                        role="user",
                        content=f"Stratosphere follow-up check [{self.ftok}]: reply with {self.ftok}",
                    ),
                ],
            )

        async def health(self, agent_id):
            return AgentHealth(agent_id=agent_id, provider=Provider.GEMINI_SPARK, connected=True)

    fake = _FakeAdapter()
    monkeypatch.setattr("stratosphere.enrollment.build_adapters", lambda _r, _c: {"gemini-spark": fake})

    receipt = await run_qualification_sequence(reg, creds, "acc-q", run_followup=True)
    assert receipt["continuity_status"] == "unconfirmed"
    assert receipt["account_identity_verified"] is False
    assert receipt["challenge_passed"] is True
    assert receipt["followup_passed"] is True
