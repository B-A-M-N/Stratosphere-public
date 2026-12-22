"""Comprehensive security, concurrency, OAuth, auth, and readiness regression tests.

Covers all P1/P2 findings from the independent implementation review:
- P1: SQLite Registry thread-safety, WAL mode, busy_timeout, foreign_keys, concurrent stress
- P1: CIMD SSRF hardening (is_global, CGNAT, ULA, IPv4-mapped IPv6, DNS pinning, rebinding, redirects)
- P1: OAuth refresh mandatory client binding & confidential/public/CIMD auth enforcement
- P2: Shared OAuth redirect URI validation (DCR + CIMD)
- P2: Public DCR rate limiting, per-publication isolation, revocation, and abandoned cleanup
- Ops: Centralized HTTP Bearer auth parser & separated /v1/health, /v1/ready, /v1/diagnostics
"""

from __future__ import annotations

import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import socket
import threading
import time
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from starlette.testclient import TestClient

from stratosphere.adapters.gemini_spark import (
    DCRRateLimiter,
    cleanup_abandoned_spark_oauth_clients,
    create_spark_publication_app,
    exchange_spark_oauth_token,
    register_spark_oauth_client,
    render_spark_consent_page,
    revoke_spark_oauth_client,
    submit_spark_consent,
)
from stratosphere.cimd import (
    CIMDMetadataResolver,
    CIMDValidationError,
    _is_public_routable_ip,
    _resolve_and_verify_host_ssrf_safe,
    is_valid_cimd_redirect_uri,
)
from stratosphere.credentials import CredentialStore
from stratosphere.models import AccountIdentity, AgentIdentity, Provider, VerificationState
from stratosphere.registry import Registry
from stratosphere.security import validate_oauth_redirect_uri


def _pkce_s256(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")


def _basic_header(cid: str, csec: str) -> str:
    raw = base64.b64encode(f"{cid}:{csec}".encode("utf-8")).decode("ascii")
    return f"Basic {raw}"


def _seed_spark_account(reg: Registry, creds: CredentialStore, alias: str, approval_code: str) -> str:
    aid = reg.new_id("spark-")
    cred_ref = f"gemini-spark:{aid}"
    reg.upsert_account(
        AccountIdentity(
            account_id=aid,
            provider=Provider.GEMINI_SPARK,
            binding_id=f"gemini-spark:{alias}",
            alias=alias,
            credential_ref=cred_ref,
        )
    )
    reg.set_oauth_approval_code(aid, approval_code)
    creds.put(
        cred_ref,
        {
            "alias": alias,
            "connected_app_label": alias,
            "callback_enabled": True,
            "oauth_approval_code": approval_code,
        },
    )
    return aid


# ---------------------------------------------------------------------------
# P1: SQLite Registry Thread-Safety & Concurrency Stress Tests
# ---------------------------------------------------------------------------


def test_p1_registry_wal_busy_timeout_foreign_keys_and_concurrent_init(tmp_path):
    db_path = tmp_path / "concurrent_init.db"

    def init_worker(_i: int) -> tuple[str, int, int]:
        r = Registry(db_path=db_path)
        mode = str(r._conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
        fk = int(r._conn.execute("PRAGMA foreign_keys").fetchone()[0])
        bt = int(r._conn.execute("PRAGMA busy_timeout").fetchone()[0])
        r.close()
        return mode, fk, bt

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(init_worker, range(12)))

    for mode, fk, bt in results:
        assert mode == "wal"
        assert fk == 1
        assert bt >= 1000


def test_p1_registry_concurrent_spark_consent_token_exchange_and_refresh(tmp_path):
    db_path = tmp_path / "oauth_stress.db"
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=tmp_path / "sec")
    acct = _seed_spark_account(reg, creds, "stress-spark", "approval-stress-123456")
    pub = "https://relay.example.com/r/pub-stress"

    st, cli = register_spark_oauth_client(
        reg,
        {"client_name": "Stress", "redirect_uris": ["https://client.example/cb"]},
        publication_id=acct,
    )
    assert st == 201
    cid = cli["client_id"]
    verifier = "v" * 48
    challenge = _pkce_s256(verifier)

    # 1. Concurrent render_spark_consent_page across 12 threads sharing one Registry instance
    def render_worker(i: int):
        return render_spark_consent_page(
            reg,
            public_base_url=pub,
            client_id=cid,
            redirect_uri="https://client.example/cb",
            response_type="code",
            code_challenge=challenge,
            code_challenge_method="S256",
            state=f"st-{i}",
            resource=f"{pub}/mcp",
            locked_account_id=acct,
        )

    with ThreadPoolExecutor(max_workers=12) as pool:
        renders = list(pool.map(render_worker, range(12)))

    assert all(code == 200 and nonce is not None for code, _html, nonce in renders)
    nonces = [nonce for _c, _h, nonce in renders]
    assert len(set(nonces)) == 12

    # 2. Concurrent consent submissions using the SAME approval_code -> exactly ONE succeeds!
    barrier = threading.Barrier(8)

    def submit_worker(nonce: str):
        barrier.wait()
        return submit_spark_consent(
            reg,
            creds,
            public_base_url=pub,
            consent_nonce=nonce,
            account_id=acct,
            approval_code="approval-stress-123456",
            decision="approve",
            locked_account_id=acct,
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        sub_results = list(pool.map(submit_worker, nonces[:8]))

    wins = [r for r in sub_results if r[0] == 302]
    assert len(wins) == 1
    auth_code = wins[0][1]["code"]

    # 3. Concurrent authorization_code exchanges -> exactly ONE succeeds!
    barrier2 = threading.Barrier(8)

    def exchange_worker(_i: int):
        barrier2.wait()
        return exchange_spark_oauth_token(
            reg,
            {
                "grant_type": "authorization_code",
                "code": auth_code,
                "client_id": cid,
                "redirect_uri": "https://client.example/cb",
                "code_verifier": verifier,
                "resource": f"{pub}/mcp",
            },
            public_base_url=pub,
            expected_account_id=acct,
            expected_resource=f"{pub}/mcp",
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        ex_results = list(pool.map(exchange_worker, range(8)))

    ex_wins = [r for r in ex_results if r[0] == 200]
    assert len(ex_wins) == 1
    rt = ex_wins[0][1]["refresh_token"]

    # 4. Concurrent refresh_token rotations -> exactly ONE succeeds!
    barrier3 = threading.Barrier(8)

    def refresh_worker(_i: int):
        barrier3.wait()
        return exchange_spark_oauth_token(
            reg,
            {
                "grant_type": "refresh_token",
                "refresh_token": rt,
                "client_id": cid,
                "resource": f"{pub}/mcp",
            },
            public_base_url=pub,
            expected_account_id=acct,
            expected_resource=f"{pub}/mcp",
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        ref_results = list(pool.map(refresh_worker, range(8)))

    ref_wins = [r for r in ref_results if r[0] == 200]
    assert len(ref_wins) == 1
    reg.close()


def test_p1_registry_concurrent_dots_writes_and_account_deletion(tmp_path):
    reg = Registry(db_path=tmp_path / "dots_stress.db")
    reg.upsert_account(AccountIdentity(account_id="acc-a", provider=Provider.OPENAI_DOTS, alias="a"))
    reg.upsert_account(AccountIdentity(account_id="acc-b", provider=Provider.OPENAI_DOTS, alias="b"))
    reg.upsert_agent(AgentIdentity(agent_id="ag-a", provider=Provider.OPENAI_DOTS, account_id="acc-a", display_name="A"))
    reg.upsert_agent(AgentIdentity(agent_id="ag-b", provider=Provider.OPENAI_DOTS, account_id="acc-b", display_name="B"))

    for i in range(15):
        reg.record_operation(f"op-a-{i}", Provider.OPENAI_DOTS.value, "acc-a", "ag-a", status="queued_by_bridge")
        reg.record_operation(f"op-b-{i}", Provider.OPENAI_DOTS.value, "acc-b", "ag-b", status="queued_by_bridge")

    errors: list[Exception] = []

    def writer_b(i: int):
        try:
            reg.complete_operation_response_detailed(f"op-b-{i}", "acc-b", f"reply-b-{i}")
            op = reg.get_operation(f"op-b-{i}")
            assert op is not None and op["account_id"] == "acc-b"
        except Exception as exc:
            errors.append(exc)

    def reader_a(i: int):
        try:
            op = reg.get_operation(f"op-a-{i}")
            if op is not None:
                assert op["account_id"] == "acc-a"
        except Exception as exc:
            errors.append(exc)

    def deleter_a():
        try:
            reg.delete_account("acc-a")
        except Exception as exc:
            errors.append(exc)

    with ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(writer_b, i) for i in range(15)]
        futs += [pool.submit(reader_a, i) for i in range(15)]
        futs.append(pool.submit(deleter_a))
        for f in futs:
            f.result()

    assert errors == []
    assert reg.get_account("acc-a") is None
    assert reg.list_operations(account_id="acc-a") == []
    assert len(reg.list_operations(account_id="acc-b")) == 15
    assert all(op["status"] == "response_received" for op in reg.list_operations(account_id="acc-b"))
    reg.close()


# ---------------------------------------------------------------------------
# P1: CIMD SSRF Protection Hardening Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "ip_str,expected",
    [
        ("100.64.0.1", False),  # CGNAT 100.64.0.0/10
        ("100.127.255.254", False),  # CGNAT upper bound
        ("10.0.0.1", False),  # RFC1918
        ("172.16.0.1", False),  # RFC1918
        ("192.168.1.1", False),  # RFC1918
        ("127.0.0.1", False),  # IPv4 loopback
        ("::1", False),  # IPv6 loopback
        ("fc00::1", False),  # IPv6 ULA
        ("fd12:3456:789a::1", False),  # IPv6 ULA
        ("::ffff:127.0.0.1", False),  # IPv4-mapped IPv6 loopback
        ("::ffff:10.0.0.1", False),  # IPv4-mapped IPv6 RFC1918
        ("::ffff:100.64.0.5", False),  # IPv4-mapped IPv6 CGNAT
        ("169.254.169.254", False),  # Link-local metadata
        ("0.0.0.0", False),  # Unspecified
        ("93.184.216.34", True),  # Globally routable IPv4
        ("2606:2800:220:1:248:1893:25c8:1946", True),  # Globally routable IPv6
    ],
)
def test_p1_cimd_ip_global_classification(ip_str: str, expected: bool):
    assert _is_public_routable_ip(ip_str) is expected


def test_p1_cimd_mixed_dns_rejected_and_dns_pinning_prevents_rebinding(monkeypatch):
    # Mixed public + private DNS response MUST reject entire hostname
    def fake_mixed_getaddrinfo(_host, _port, **_kw):
        return [
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443)),
            (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("100.64.0.10", 443)),
        ]

    monkeypatch.setattr(socket, "getaddrinfo", fake_mixed_getaddrinfo)
    with pytest.raises(CIMDValidationError) as exc:
        _resolve_and_verify_host_ssrf_safe("mixed.example", 443)
    assert exc.value.code == "cimd_ssrf_blocked"

    # DNS rebinding defense: resolver pins connection to validated IP AND preserves Host + SNI
    calls = {"dns": 0}

    def fake_rebinding_getaddrinfo(_host, _port, **_kw):
        calls["dns"] += 1
        if calls["dns"] == 1:
            return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
        # A second lookup would rebind to loopback — must NOT happen during HTTP fetch!
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_rebinding_getaddrinfo)

    cid = "https://cimd.example/oauth/client.json"
    observed = {}

    def handler(request: httpx.Request) -> httpx.Response:
        observed["url"] = str(request.url)
        observed["host"] = request.headers.get("host")
        observed["sni"] = request.extensions.get("sni_hostname")
        return httpx.Response(
            200,
            json={
                "client_id": cid,
                "client_name": "Pinned Client",
                "redirect_uris": ["https://cimd.example/cb"],
                "token_endpoint_auth_method": "none",
            },
        )

    resolver = CIMDMetadataResolver(transport=httpx.MockTransport(handler), skip_dns_check=False)
    meta = resolver.resolve(cid)
    assert meta.client_id == cid
    assert calls["dns"] == 1
    assert observed["url"] == "https://93.184.216.34/oauth/client.json"
    assert observed["host"] == "cimd.example"
    assert observed["sni"] == "cimd.example"


def test_p1_cimd_connected_peer_ssrf_check_and_redirect_rejection(monkeypatch):
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda _h, _p, **_kw: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )

    class _FakeStream:
        def get_extra_info(self, key: str):
            return ("127.0.0.1", 443) if key == "peername" else None

    def peer_rebind_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"client_id": "https://rebind.example/c.json", "redirect_uris": ["https://rebind.example/cb"]},
            extensions={"network_stream": _FakeStream()},
        )

    resolver = CIMDMetadataResolver(transport=httpx.MockTransport(peer_rebind_handler), skip_dns_check=False)
    with pytest.raises(CIMDValidationError) as exc:
        resolver.resolve("https://rebind.example/c.json")
    assert exc.value.code == "cimd_ssrf_blocked"

    # Redirect-based SSRF attempt must be rejected
    def redirect_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(302, headers={"Location": "http://169.254.169.254/latest/meta-data"})

    resolver2 = CIMDMetadataResolver(transport=httpx.MockTransport(redirect_handler), skip_dns_check=False)
    with pytest.raises(CIMDValidationError) as exc2:
        resolver2.resolve("https://redir.example/c.json")
    assert exc2.value.code == "cimd_redirect_disallowed"


# ---------------------------------------------------------------------------
# P1: OAuth Refresh Mandatory Client Binding Tests
# ---------------------------------------------------------------------------


def test_p1_oauth_refresh_mandatory_client_binding_confidential_and_cimd(tmp_path):
    reg = Registry(db_path=tmp_path / "oauth_bind.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    acct_a = _seed_spark_account(reg, creds, "acct-a", "code-a-11111111")
    acct_b = _seed_spark_account(reg, creds, "acct-b", "code-b-22222222")
    pub_a = "https://relay.example.com/r/pubA"
    pub_b = "https://relay.example.com/r/pubB"

    # Register confidential client on pub_a
    st, conf_cli = register_spark_oauth_client(
        reg,
        {
            "client_name": "Confidential",
            "redirect_uris": ["https://conf.example/cb"],
            "token_endpoint_auth_method": "client_secret_basic",
        },
        publication_id=acct_a,
    )
    assert st == 201
    conf_id = conf_cli["client_id"]
    conf_sec = conf_cli["client_secret"]

    # Register second client to test wrong client_id
    st2, other_cli = register_spark_oauth_client(
        reg,
        {"client_name": "Other", "redirect_uris": ["https://other.example/cb"]},
        publication_id=acct_a,
    )
    assert st2 == 201
    other_id = other_cli["client_id"]

    # Mint refresh token for confidential client
    now = time.time()
    reg.issue_oauth_tokens(
        "at-conf-1",
        "rt-conf-1",
        acct_a,
        conf_id,
        f"{pub_a}/mcp",
        "stratosphere:spark",
        now + 3600,
        now + 86400,
    )

    # 1. Refresh without client_id -> rejected
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1"},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
    )
    assert s == 400 and body["error"] == "invalid_request"

    # 2. Refresh with wrong client_id -> rejected WITHOUT consuming rt-conf-1
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1", "client_id": other_id},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
    )
    assert s == 400 and body["error"] == "invalid_grant"

    # 3. Confidential client without secret -> rejected (401)
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1", "client_id": conf_id},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
    )
    assert s == 401 and body["error"] == "invalid_client"

    # 4. Confidential client with wrong secret -> rejected (401)
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1"},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
        authorization_header=_basic_header(conf_id, "wrong-secret"),
    )
    assert s == 401 and body["error"] == "invalid_client"

    # 5. Conflicting auth methods (Basic + form client_secret) -> rejected (400)
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1", "client_secret": conf_sec},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
        authorization_header=_basic_header(conf_id, conf_sec),
    )
    assert s == 400 and body["error"] == "invalid_request"

    # 6. Cross-publication refresh -> rejected WITHOUT consuming rt-conf-1
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1"},
        public_base_url=pub_b,
        expected_account_id=acct_b,
        expected_resource=f"{pub_b}/mcp",
        authorization_header=_basic_header(conf_id, conf_sec),
    )
    assert s in (400, 401)

    # 7. Correct confidential client refresh via Basic auth -> ACCEPTED!
    s, body = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-conf-1"},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
        authorization_header=_basic_header(conf_id, conf_sec),
    )
    assert s == 200 and body["access_token"] and body["refresh_token"]

    # 8. Public CIMD client refresh: rejects client_secret, accepts auth_method=none
    cimd_id = "https://accountlinking.google.com/clientidmetadata/test-app"
    reg.issue_oauth_tokens(
        "at-cimd-1",
        "rt-cimd-1",
        acct_a,
        cimd_id,
        f"{pub_a}/mcp",
        "stratosphere:spark",
        now + 3600,
        now + 86400,
    )
    s_bad, _ = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-cimd-1", "client_id": cimd_id, "client_secret": "nope"},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
    )
    assert s_bad == 401

    s_ok, body_ok = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": "rt-cimd-1", "client_id": cimd_id},
        public_base_url=pub_a,
        expected_account_id=acct_a,
        expected_resource=f"{pub_a}/mcp",
    )
    assert s_ok == 200 and body_ok["refresh_token"] != "rt-cimd-1"
    reg.close()


# ---------------------------------------------------------------------------
# P2: Shared OAuth Redirect URI Validation Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "uri,valid",
    [
        ("https://oauth-redirect.googleusercontent.com/r/app", True),
        ("https://example.com:8443/callback?x=1", True),
        ("http://127.0.0.1:8080/cb", True),
        ("http://localhost/cb", True),
        ("http://[::1]:8080/cb", True),
        ("https://user:pass@example.com/cb", False),  # embedded credentials
        ("https://user@example.com/cb", False),  # embedded username
        ("https://example.com/cb#fragment", False),  # fragment
        ("https://[::1/cb", False),  # malformed IPv6
        ("https://example.com:99999/cb", False),  # invalid port
        ("https://example.com:0/cb", False),  # port 0
        ("https://example.com\\@evil.com/cb", False),  # backslash authority
        ("http://example.com/cb", False),  # non-loopback HTTP
        ("javascript:alert(1)", False),  # bad scheme
        ("/relative/path", False),  # relative URI
        (" https://example.com/cb", False),  # leading whitespace
        ("https://example.com/cb\n", False),  # control char
    ],
)
def test_p2_shared_redirect_uri_validation_dcr_and_cimd(uri: str, valid: bool):
    assert validate_oauth_redirect_uri(uri) is valid
    assert is_valid_cimd_redirect_uri(uri) is valid


# ---------------------------------------------------------------------------
# P2: Public DCR Exhaustion, Rate Limiting, Publication Isolation & Cleanup
# ---------------------------------------------------------------------------


def test_p2_dcr_rate_limit_publication_isolation_revocation_and_cleanup(tmp_path):
    reg = Registry(db_path=tmp_path / "dcr.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    acct_a = _seed_spark_account(reg, creds, "dcr-a", "code-a")
    acct_b = _seed_spark_account(reg, creds, "dcr-b", "code-b")

    # 1. Rate limiter blocks bursts per source
    limiter = DCRRateLimiter(max_requests=2, window_seconds=60.0)
    app_a = create_spark_publication_app(
        reg,
        creds,
        acct_a,
        public_base_url="https://relay.example.com/r/pubA",
        dcr_rate_limiter=limiter,
        dcr_max_clients=3,
    )
    app_b = create_spark_publication_app(
        reg,
        creds,
        acct_b,
        public_base_url="https://relay.example.com/r/pubB",
        dcr_rate_limiter=DCRRateLimiter(max_requests=10, window_seconds=60.0),
        dcr_max_clients=3,
    )
    client_a = TestClient(app_a)
    client_b = TestClient(app_b)

    r1 = client_a.post("/oauth/register", json={"client_name": "C1", "redirect_uris": ["https://a.example/cb"]})
    r2 = client_a.post("/oauth/register", json={"client_name": "C2", "redirect_uris": ["https://a.example/cb"]})
    r3 = client_a.post("/oauth/register", json={"client_name": "C3", "redirect_uris": ["https://a.example/cb"]})
    assert r1.status_code == 201 and r2.status_code == 201
    assert r3.status_code == 429 and r3.json()["error"] == "too_many_requests"

    # 2. Exhausting pub_a's client quota (max_clients=3) does NOT block pub_b!
    limiter.reset()
    r3_ok = client_a.post("/oauth/register", json={"client_name": "C3", "redirect_uris": ["https://a.example/cb"]})
    assert r3_ok.status_code == 201
    limiter.reset()
    r4_full = client_a.post("/oauth/register", json={"client_name": "C4", "redirect_uris": ["https://a.example/cb"]})
    assert r4_full.status_code == 429 and r4_full.json()["error"] == "registration_limit_reached"

    rb1 = client_b.post("/oauth/register", json={"client_name": "B1", "redirect_uris": ["https://b.example/cb"]})
    assert rb1.status_code == 201

    # 3. Explicit revocation frees capacity AND invalidates the client's tokens
    cid1 = r1.json()["client_id"]
    now = time.time()
    reg.issue_oauth_tokens("at-rev", "rt-rev", acct_a, cid1, "https://relay.example.com/r/pubA/mcp", "stratosphere:spark", now + 3600, now + 86400)
    assert revoke_spark_oauth_client(reg, cid1, publication_id=acct_a) is True
    assert reg.get_oauth_client(cid1) is None
    assert reg.get_active_oauth_access_token("at-rev", time.time()) is None

    # Now pub_a can register again!
    limiter.reset()
    r_recover = client_a.post("/oauth/register", json={"client_name": "Recovered", "redirect_uris": ["https://a.example/cb"]})
    assert r_recover.status_code == 201

    # 4. Administrative cleanup removes abandoned clients with no active tokens
    cleaned = cleanup_abandoned_spark_oauth_clients(reg, max_idle_seconds=0.0, publication_id=acct_a)
    assert cleaned >= 1
    reg.close()


# ---------------------------------------------------------------------------
# Ops: Centralized HTTP Bearer Auth & Readiness Semantics
# ---------------------------------------------------------------------------


def test_ops_centralized_bearer_auth_and_readiness_semantics(tmp_path, monkeypatch):
    import stratosphere.service as svc

    reg = Registry(db_path=tmp_path / "svc_ops.db")
    creds = CredentialStore(store_dir=tmp_path / "svc_sec")
    monkeypatch.setattr(svc, "REGISTRY", reg)
    monkeypatch.setattr(svc, "CREDS", creds)
    monkeypatch.setenv("STRATOSPHERE_API_TOKEN", "super-secret-api-token")

    client = TestClient(svc.app)

    # /v1/health and /v1/ready are accessible without API token
    h = client.get("/v1/health")
    assert h.status_code == 200 and h.json()["status"] == "ok"

    r = client.get("/v1/ready")
    assert r.status_code == 200
    rdata = r.json()
    assert rdata["ready"] is True
    assert rdata["checks"]["registry"]["ok"] is True
    assert rdata["checks"]["registry"]["journal_mode"] == "wal"
    assert rdata["checks"]["credentials"]["ok"] is True

    # Even with a degraded/disconnected provider account, /v1/ready stays 200!
    reg.upsert_account(
        AccountIdentity(
            account_id="acc-degraded",
            provider=Provider.POKE,
            alias="broken-poke",
            verification_status=VerificationState.DEGRADED.value,
        )
    )
    assert client.get("/v1/ready").status_code == 200

    # Strict Bearer parsing rejects raw token, Basic, empty Bearer, extra tokens
    for bad_auth in [
        {},
        {"Authorization": "super-secret-api-token"},  # missing Bearer scheme!
        {"Authorization": "Basic c3VwZXI6c2VjcmV0"},
        {"Authorization": "Bearer "},
        {"Authorization": "Bearer super-secret-api-token extra"},
        {"Authorization": "Bearer wrong-token"},
    ]:
        resp = client.get("/v1/accounts", headers=bad_auth)
        assert resp.status_code == 401, f"expected 401 for {bad_auth}"

    # Valid Bearer token accesses /v1/accounts and /v1/diagnostics
    ok_headers = {"Authorization": "Bearer super-secret-api-token"}
    assert client.get("/v1/accounts", headers=ok_headers).status_code == 200
    diag = client.get("/v1/diagnostics", headers=ok_headers)
    assert diag.status_code == 200
    djson = diag.json()
    assert djson["core"]["ready"] is True
    assert djson["providers"]["poke"]["enrolled_accounts"] == 1
    assert djson["providers"]["poke"]["accounts"][0]["verification_status"] == VerificationState.DEGRADED.value

    # Diagnostics requires auth
    assert client.get("/v1/diagnostics").status_code == 401
    reg.close()
