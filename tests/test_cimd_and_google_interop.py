"""Regression and security tests for OAuth Client ID Metadata Documents (CIMD)
and Google Gemini Spark MCP 2025-11-25 interoperability.
"""

from __future__ import annotations

import base64
import hashlib
import json
import re
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from starlette.testclient import TestClient

from stratosphere.adapters.gemini_spark import (
    DEFAULT_SPARK_SCOPE,
    create_spark_publication_app,
    spark_oauth_authorization_server_metadata,
)
from stratosphere.cimd import (
    CIMDMetadataResolver,
    CIMDValidationError,
    MAX_CIMD_BYTES,
    is_valid_cimd_client_id,
    parse_cimd_document,
)
from stratosphere.credentials import CredentialStore
from stratosphere.models import AccountIdentity, Provider, VerificationState
from stratosphere.registry import Registry


def _pkce_s256(verifier: str) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")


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


def test_cimd_client_id_syntax_and_ssrf_rules():
    assert is_valid_cimd_client_id("https://accountlinking.google.com/clientidmetadata/custom-mcp-1")
    # Forbidden shapes per draft-ietf-oauth-client-id-metadata-document + SSRF defense
    for bad in [
        "",
        "not-a-url",
        "http://accountlinking.google.com/clientidmetadata/app",
        "https://accountlinking.google.com",
        "https://accountlinking.google.com/",
        "https://accountlinking.google.com/clientidmetadata/app#frag",
        "https://accountlinking.google.com/clientidmetadata/../secret",
        "https://user:pass@accountlinking.google.com/meta.json",
        "https://127.0.0.1/meta.json",
        "https://169.254.169.254/latest/meta-data",
        "https://[::1]/meta.json",
        "https://localhost/meta.json",
        "https://printer.local/meta.json",
    ]:
        assert not is_valid_cimd_client_id(bad), f"expected reject for {bad!r}"


def test_cimd_document_validation_negative_cases():
    cid = "https://accountlinking.google.com/clientidmetadata/app-1"
    valid_doc = {
        "client_id": cid,
        "client_name": "Google Gemini Spark",
        "redirect_uris": ["https://oauth-redirect.googleusercontent.com/r/user_bound_custom-mcp-abc"],
        "token_endpoint_auth_method": "none",
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
    }
    raw_ok = json.dumps(valid_doc).encode("utf-8")
    parsed = parse_cimd_document(cid, raw_ok, status_code=200, redirected=False)
    assert parsed.client_id == cid
    assert parsed.redirect_uris == ("https://oauth-redirect.googleusercontent.com/r/user_bound_custom-mcp-abc",)

    # Redirected response rejected
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, raw_ok, status_code=200, redirected=True)
    assert exc.value.code == "cimd_redirect_disallowed"

    # Oversized response rejected
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, b"x" * MAX_CIMD_BYTES, status_code=200, redirected=False)
    assert exc.value.code == "cimd_size_invalid"

    # Non-RFC8259 JSON constant rejected
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, b'{"client_id": NaN}', status_code=200, redirected=False)
    assert exc.value.code == "cimd_invalid_json"

    # client_id mismatch rejected
    wrong_id = dict(valid_doc, client_id="https://evil.example/meta.json")
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, json.dumps(wrong_id).encode(), status_code=200, redirected=False)
    assert exc.value.code == "cimd_client_id_mismatch"

    # Symmetric client_secret auth method forbidden by CIMD spec
    bad_auth = dict(valid_doc, token_endpoint_auth_method="client_secret_post")
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, json.dumps(bad_auth).encode(), status_code=200, redirected=False)
    assert exc.value.code == "cimd_unsupported_auth_method"

    # Fragment in redirect_uri rejected
    bad_redir = dict(valid_doc, redirect_uris=["https://oauth-redirect.googleusercontent.com/r/x#frag"])
    with pytest.raises(CIMDValidationError) as exc:
        parse_cimd_document(cid, json.dumps(bad_redir).encode(), status_code=200, redirected=False)
    assert exc.value.code == "cimd_invalid_redirect_uris"


def test_spark_cimd_cross_origin_google_gemini_end_to_end_and_isolation(tmp_path):
    """Simulate Google Gemini Spark's exact cross-origin CIMD flow (cf. home-assistant/core #176282):
    client_id on accountlinking.google.com + redirect_uri on oauth-redirect.googleusercontent.com.
    """
    reg = Registry(db_path=tmp_path / "spark_cimd.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    acct_a = _seed_spark_account(reg, creds, "personal", "approval-a-secret-123456")
    acct_b = _seed_spark_account(reg, creds, "business-1", "approval-b-secret-654321")

    google_cimd_id = "https://accountlinking.google.com/clientidmetadata/gemini-spark-custom"
    google_redirect = "https://oauth-redirect.googleusercontent.com/r/user_bound_custom-mcp-1ba99a859c8e73281a26ed7a"
    fetch_count = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        fetch_count["n"] += 1
        assert str(request.url) == google_cimd_id
        return httpx.Response(
            200,
            json={
                "client_id": google_cimd_id,
                "client_name": "Google Gemini Connected App",
                "redirect_uris": [google_redirect],
                "token_endpoint_auth_method": "none",
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"],
            },
            headers={"Cache-Control": "max-age=600"},
        )

    resolver = CIMDMetadataResolver(transport=httpx.MockTransport(handler), skip_dns_check=True)
    pub_a = "https://relay.example.com/r/pubA-cimd-test"
    pub_b = "https://relay.example.com/r/pubB-cimd-test"

    app_a = create_spark_publication_app(reg, creds, acct_a, public_base_url=pub_a, cimd_resolver=resolver)
    app_b = create_spark_publication_app(reg, creds, acct_b, public_base_url=pub_b, cimd_resolver=resolver)
    client_a = TestClient(app_a)
    client_b = TestClient(app_b)

    # 1. AS discovery advertises client_id_metadata_document_supported: true
    as_meta = client_a.get("/.well-known/oauth-authorization-server").json()
    assert as_meta["client_id_metadata_document_supported"] is True
    assert as_meta["authorization_response_iss_parameter_supported"] is True
    assert as_meta["issuer"] == f"{pub_a}/oauth"

    # 2. Unauthenticated POST /mcp returns FastMCP-compatible empty-body 401
    r401 = client_a.post(
        "/mcp",
        headers={"Accept": "application/json, text/event-stream", "Mcp-Protocol-Version": "2025-11-25"},
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
    )
    assert r401.status_code == 401
    assert r401.content == b""
    assert "resource_metadata=" in r401.headers["www-authenticate"]

    # 3. Unregistered cross-origin redirect_uri MUST be rejected even with valid CIMD client_id
    verifier = "google-pkce-verifier-0123456789abcdef0123456789abcdef"
    challenge = _pkce_s256(verifier)
    r_bad_redir = client_a.get(
        "/oauth/authorize",
        params={
            "client_id": google_cimd_id,
            "redirect_uri": "https://evil.example/steal",
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-1",
            "resource": f"{pub_a}/mcp",
        },
    )
    assert r_bad_redir.status_code == 400
    assert fetch_count["n"] == 1

    # 4. Exact Google cross-origin redirect_uri succeeds (served from TTL cache -> still 1 fetch!)
    r_auth = client_a.get(
        "/oauth/authorize",
        params={
            "client_id": google_cimd_id,
            "redirect_uri": google_redirect,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-google-1",
            "resource": f"{pub_a}/mcp",
            "scope": DEFAULT_SPARK_SCOPE,
        },
    )
    assert r_auth.status_code == 200
    assert "Google Gemini Connected App" in r_auth.text
    assert fetch_count["n"] == 1  # TTL cache hit

    m = re.search(r'name="consent_nonce"\s+value="([^"]+)"', r_auth.text)
    assert m is not None
    nonce = m.group(1)

    # 5. Owner approves consent -> 302 with code, state, AND RFC 9207 iss
    r_post = client_a.post(
        "/oauth/authorize",
        data={
            "consent_nonce": nonce,
            "account_id": acct_a,
            "approval_code": "approval-a-secret-123456",
            "decision": "approve",
        },
        follow_redirects=False,
    )
    assert r_post.status_code == 302
    loc = urlsplit(r_post.headers["location"])
    qs = parse_qs(loc.query)
    assert f"{loc.scheme}://{loc.netloc}{loc.path}" == google_redirect
    assert qs["state"] == ["st-google-1"]
    assert qs["iss"] == [f"{pub_a}/oauth"]
    auth_code = qs["code"][0]

    # 6. Cross-publication token exchange attempt on Account B fails WITHOUT consuming Account A's code
    r_cross = client_b.post(
        "/oauth/token",
        data={
            "grant_type": "authorization_code",
            "code": auth_code,
            "client_id": google_cimd_id,
            "redirect_uri": google_redirect,
            "code_verifier": verifier,
        },
    )
    assert r_cross.status_code == 400

    # 7. Legitimate token exchange on Account A succeeds with Cache-Control: no-store
    r_tok = client_a.post(
        "/oauth/token",
        data={
            "grant_type": "authorization_code",
            "code": auth_code,
            "client_id": google_cimd_id,
            "redirect_uri": google_redirect,
            "code_verifier": verifier,
            "resource": f"{pub_a}/mcp",
        },
    )
    assert r_tok.status_code == 200
    assert r_tok.headers.get("cache-control") == "no-store"
    tok_data = r_tok.json()
    access_token = tok_data["access_token"]

    # 8. Authenticated MCP 2025-11-25 initialize + tools/list succeed on Account A, fail on Account B
    mcp_hdrs = {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json, text/event-stream",
        "Mcp-Protocol-Version": "2025-11-25",
    }
    r_init = client_a.post(
        "/mcp",
        headers=mcp_hdrs,
        json={"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-11-25"}},
    )
    assert r_init.status_code == 200
    assert r_init.json()["result"]["protocolVersion"] == "2025-11-25"

    r_tools = client_a.post("/mcp", headers=mcp_hdrs, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}})
    assert r_tools.status_code == 200
    tool_names = [t["name"] for t in r_tools.json()["result"]["tools"]]
    assert "poll_stratosphere_tasks" in tool_names

    # Cross-account MCP call rejected
    assert client_b.post("/mcp", headers=mcp_hdrs, json={"jsonrpc": "2.0", "id": 3, "method": "tools/list", "params": {}}).status_code == 401
