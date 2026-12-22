"""FastAPI service for Stratosphere."""

from __future__ import annotations

import json
import os
import secrets
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse

from .adapters.gemini_apps_web import GeminiAppsWebAdapter
from .adapters.gemini_spark import (
    GeminiSparkAdapter,
    _canonical_public_origin,
    exchange_spark_oauth_token,
    handle_spark_mcp_jsonrpc,
    register_spark_oauth_client,
    render_spark_consent_page,
    spark_oauth_authorization_server_metadata,
    spark_oauth_protected_resource_metadata,
    submit_spark_consent,
)
from .adapters.google_genai_interactions import GoogleGenAIInteractionsAdapter
from .adapters.hark import HarkAdapter
from .adapters.instinct import InstinctAdapter
from .adapters.meta_muse import MuseAdapter
from .adapters.openai_dots import DotsAdapter
from .adapters.poke import PokeAdapter, handle_poke_mcp_jsonrpc
from .adapters.stubs import StubAdapter
from .credentials import CredentialStore
from .models import (
    AuthRequest,
    ConversationRequest,
    HistoryRequest,
    NativeOperationRequest,
    Provider,
    SendRequest,
)
from .registry import Registry


def _default_registry() -> Registry:
    db_env = os.environ.get("STRATOSPHERE_DB_PATH")
    return Registry(db_path=Path(db_env)) if db_env else Registry()


def _default_creds() -> CredentialStore:
    sec_env = os.environ.get("STRATOSPHERE_SECRETS_DIR")
    return CredentialStore(store_dir=Path(sec_env)) if sec_env else CredentialStore()


REGISTRY = _default_registry()
CREDS = _default_creds()


def adapters(registry: Registry = REGISTRY, creds: CredentialStore = CREDS) -> dict:
    return {
        "openai-dots": DotsAdapter(registry, creds),
        "meta-muse": MuseAdapter(registry, creds),
        "poke": PokeAdapter(registry, creds),
        "hark": HarkAdapter(registry, creds),
        "fasho": StubAdapter(Provider.FASHO, registry, creds),
        "gemini-spark": GeminiSparkAdapter(registry, creds),
        "instinct": InstinctAdapter(registry, creds),
        "google-genai-interactions": GoogleGenAIInteractionsAdapter(registry, creds),
        "gemini-apps-web": GeminiAppsWebAdapter(registry, creds),
    }


ADAPTERS = adapters()


def get_adapter(provider: str):
    a = ADAPTERS.get(provider)
    if not a:
        raise HTTPException(404, f"unknown provider {provider}")
    return a


_LOOPBACK_CLIENT_HOSTS = frozenset({"127.0.0.1", "::1", "localhost", "testclient"})


def extract_bearer_token(request: Request) -> tuple[Optional[str], Optional[str]]:
    """Strictly parse HTTP Authorization: Bearer <token> from request headers.

    Returns (token, error_detail). Rejects multiple/conflicting Authorization headers,
    missing Bearer scheme, empty tokens, or tokens containing whitespace.
    """
    auth_values = request.headers.getlist("authorization")
    if not auth_values:
        return None, "missing_authorization"
    if len(auth_values) > 1:
        return None, "conflicting_authorization_headers"
    raw = auth_values[0].strip()
    if not raw:
        return None, "empty_authorization"
    parts = raw.split()
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1]:
        return None, "invalid_bearer_header"
    return parts[1], None


@dataclass(frozen=True)
class AuthPrincipal:
    role: str  # "operator" | "scoped"
    token_id: Optional[str] = None
    allowed_agent_ids: frozenset[str] = frozenset()
    scopes: frozenset[str] = frozenset()

    @property
    def is_operator(self) -> bool:
        return self.role == "operator"


def authenticate_request(request: Request) -> AuthPrincipal:
    """Single centralized authentication check used by both middleware and route dependencies.

    Distinguishes operator credentials (STRATOSPHERE_API_TOKEN or local loopback when unset)
    from narrowly scoped per-agent dispatch/result tokens (st_tok_*).
    """
    expected = os.environ.get("STRATOSPHERE_API_TOKEN")
    client_host = request.client.host if request.client else ""
    has_auth_header = bool(request.headers.getlist("authorization"))

    if expected:
        token, err = extract_bearer_token(request)
        if err is not None or token is None:
            raise HTTPException(401, "unauthorized")
        if secrets.compare_digest(token.encode("utf-8"), expected.encode("utf-8")):
            return AuthPrincipal(role="operator")
        scoped = REGISTRY.lookup_scoped_token(token)
        if scoped is not None:
            return AuthPrincipal(
                role="scoped",
                token_id=scoped["token_id"],
                allowed_agent_ids=frozenset(scoped["allowed_agent_ids"]),
                scopes=frozenset(scoped["scopes"]),
            )
        raise HTTPException(401, "unauthorized")

    if has_auth_header:
        token, err = extract_bearer_token(request)
        if err is not None or token is None:
            raise HTTPException(401, "unauthorized")
        scoped = REGISTRY.lookup_scoped_token(token)
        if scoped is not None:
            return AuthPrincipal(
                role="scoped",
                token_id=scoped["token_id"],
                allowed_agent_ids=frozenset(scoped["allowed_agent_ids"]),
                scopes=frozenset(scoped["scopes"]),
            )
        raise HTTPException(401, "unauthorized")

    if client_host not in _LOOPBACK_CLIENT_HOSTS:
        raise HTTPException(401, "unauthorized: set STRATOSPHERE_API_TOKEN for remote access")
    return AuthPrincipal(role="operator")


def require_auth(request: Request) -> AuthPrincipal:
    return authenticate_request(request)


def require_operator(request: Request) -> AuthPrincipal:
    principal = authenticate_request(request)
    if not principal.is_operator:
        raise HTTPException(403, "operator_scope_required")
    return principal


def _enforce_agent_scope(principal: AuthPrincipal, agent_id: str, required_scope: str) -> None:
    if principal.is_operator:
        return
    if agent_id not in principal.allowed_agent_ids or required_scope not in principal.scopes:
        raise HTTPException(403, "agent_scope_denied")


def _redact_account(acc):
    d = acc.model_dump()
    d["credential_ref"] = None
    return d


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    REGISTRY.close()


app = FastAPI(title="Stratosphere", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def auth_middleware(request: Request, call_next):
    path = request.url.path
    if (
        path in ("/v1/health", "/v1/ready")
        or path.startswith("/v1/callbacks/poke/")
        or path.startswith("/v1/callbacks/spark/")
        or path.startswith("/v1/oauth/spark/")
        or path.startswith("/.well-known/oauth-")
    ):
        return await call_next(request)
    if not path.startswith("/v1"):
        return await call_next(request)
    try:
        authenticate_request(request)
    except HTTPException as exc:
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})
    return await call_next(request)


@app.get("/v1/health")
async def health():
    """Liveness check: process is alive."""
    return {"status": "ok", "version": "0.1.0"}


def _check_core_readiness() -> dict:
    db_ok = False
    wal_mode = "unknown"
    try:
        row = REGISTRY._conn.execute("PRAGMA journal_mode").fetchone()
        wal_mode = str(row[0]).lower() if row else "unknown"
        REGISTRY.list_accounts()
        db_ok = True
    except Exception:
        db_ok = False

    creds_ok = False
    try:
        creds_ok = CREDS.store_dir.exists() and os.access(CREDS.store_dir, os.R_OK | os.W_OK)
    except Exception:
        creds_ok = False

    ready_flag = db_ok and creds_ok
    return {
        "ready": ready_flag,
        "service": "ok" if ready_flag else "degraded",
        "checks": {
            "registry": {"ok": db_ok, "journal_mode": wal_mode},
            "credentials": {"ok": creds_ok},
        },
    }


@app.get("/v1/ready")
async def ready():
    """Readiness check: core application dependencies (SQLite registry + credential store) are ready.

    Individual provider disconnects do NOT make the service unready.
    """
    status = _check_core_readiness()
    return JSONResponse(status, status_code=200 if status["ready"] else 503)


@app.get("/v1/diagnostics")
async def diagnostics(_=Depends(require_operator)):
    """Detailed subsystem and per-provider diagnostics."""
    core = _check_core_readiness()
    accounts = REGISTRY.list_accounts()
    agents = REGISTRY.list_agents()
    unresolved = REGISTRY.list_unresolved_operations()
    providers_summary: dict[str, dict] = {}
    for prov in Provider:
        p_accounts = [a for a in accounts if a.provider == prov]
        providers_summary[prov.value] = {
            "enrolled_accounts": len(p_accounts),
            "accounts": [
                {
                    "account_id": a.account_id,
                    "alias": a.alias,
                    "verification_status": a.verification_status,
                    "verified_at": a.verified_at.isoformat() if a.verified_at else None,
                }
                for a in p_accounts
            ],
        }
    return {
        "status": "ok" if core["ready"] else "degraded",
        "version": "0.1.0",
        "core": core,
        "counts": {
            "accounts": len(accounts),
            "agents": len(agents),
            "unresolved_operations": len(unresolved),
        },
        "providers": providers_summary,
    }


@app.get("/v1/accounts")
async def list_accounts(provider: Optional[str] = None, _=Depends(require_operator)):
    prov = Provider(provider) if provider else None
    accs = REGISTRY.list_accounts(prov)
    return {"accounts": [_redact_account(a) for a in accs]}


@app.post("/v1/accounts/enroll")
async def enroll_account(req: AuthRequest, _=Depends(require_operator)):
    adapter = get_adapter(req.provider.value)
    result = await adapter.authenticate(req)
    if not result.success:
        raise HTTPException(
            400,
            {"error_code": result.error_code or "enrollment_failed", "error": result.error or "enrollment failed"},
        )
    r = result.model_dump()
    if r.get("identity"):
        r["identity"]["credential_ref"] = None
    return r


@app.post("/v1/accounts/{account_id}/verify")
async def verify_account(account_id: str, body: dict = {}, _=Depends(require_operator)):
    acc = REGISTRY.get_account(account_id)
    if not acc:
        raise HTTPException(404, "account not found")
    adapter = get_adapter(acc.provider.value)
    try:
        res = await adapter.verify_account(
            account_id,
            run_challenge=bool(body.get("run_challenge", False)),
            challenge_timeout_s=int(body.get("challenge_timeout_s", 30)),
        )
    except NotImplementedError:
        raise HTTPException(501, "account verification not supported by provider")
    return res.model_dump()


@app.post("/v1/accounts/{account_id}/disable")
async def disable_account(account_id: str, body: dict = {}, _=Depends(require_operator)):
    reason = str(body.get("reason") or "operator_disabled")
    acc = REGISTRY.disable_account(account_id, reason=reason)
    if not acc:
        raise HTTPException(404, "account not found")
    return {"disabled": True, "account": _redact_account(acc)}


@app.get("/v1/accounts/{account_id}")
async def get_account(account_id: str, _=Depends(require_operator)):
    acc = REGISTRY.get_account(account_id)
    if not acc:
        raise HTTPException(404, "account not found")
    return _redact_account(acc)


@app.delete("/v1/accounts/{account_id}")
async def delete_account(account_id: str, _=Depends(require_operator)):
    acc = REGISTRY.get_account(account_id)
    if acc and acc.credential_ref:
        CREDS.delete(acc.credential_ref)
    REGISTRY.delete_account(account_id)
    return {"deleted": account_id}


@app.post("/v1/tokens")
async def create_scoped_token(body: dict, _=Depends(require_operator)):
    label = str(body.get("label") or "").strip()
    allowed_agent_ids = body.get("allowed_agent_ids")
    scopes = body.get("scopes")
    if not isinstance(allowed_agent_ids, list):
        raise HTTPException(400, "allowed_agent_ids must be a non-empty list of agent IDs")
    if scopes is not None and not isinstance(scopes, list):
        raise HTTPException(400, "scopes must be a list of scope strings")
    try:
        meta, raw_token = REGISTRY.create_scoped_token(label, allowed_agent_ids, scopes=scopes)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    return {"token": raw_token, **meta}


@app.get("/v1/tokens")
async def list_scoped_tokens(_=Depends(require_operator)):
    return {"tokens": REGISTRY.list_scoped_tokens()}


@app.delete("/v1/tokens/{token_id}")
async def revoke_scoped_token(token_id: str, _=Depends(require_operator)):
    revoked = REGISTRY.revoke_scoped_token(token_id)
    if not revoked:
        raise HTTPException(404, "token not found or already revoked")
    return {"revoked": True, "token_id": token_id}


@app.get("/v1/agents")
async def list_agents(account_id: Optional[str] = None, principal: AuthPrincipal = Depends(require_auth)):
    ags = REGISTRY.list_agents(account_id)
    if not principal.is_operator:
        ags = [a for a in ags if a.agent_id in principal.allowed_agent_ids]
    return {"agents": [a.model_dump() for a in ags]}


@app.get("/v1/agents/{agent_id}")
async def get_agent(agent_id: str, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_health")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    return ag.model_dump()


@app.get("/v1/agents/{agent_id}/capabilities")
async def caps(agent_id: str, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_health")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    c = await adapter.capabilities(agent_id)
    return c.model_dump()


@app.get("/v1/agents/{agent_id}/health")
async def agent_health(agent_id: str, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_health")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    h = await adapter.health(agent_id)
    return h.model_dump()


@app.post("/v1/agents/{agent_id}/messages")
async def send_message(agent_id: str, body: dict, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "dispatch")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    req = SendRequest(
        agent_id=agent_id,
        content=body.get("content", ""),
        conversation_id=body.get("conversation_id"),
        target_local_request_id=body.get("target_local_request_id"),
        channel=body.get("channel"),
        attachments=body.get("attachments", []),
        wait=bool(body.get("wait", False)),
        timeout_s=int(body.get("timeout_s", 60)),
        correlation_id=body.get("correlation_id"),
        idempotency_key=body.get("idempotency_key"),
        allow_override_unresolved=bool(body.get("allow_override_unresolved", False)),
    )
    try:
        receipt = await adapter.send(req)
    except Exception:
        raise HTTPException(500, "send failed")
    return receipt.model_dump()


@app.get("/v1/agents/{agent_id}/results/{local_request_id}")
async def get_operation_result(agent_id: str, local_request_id: str, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_result")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    try:
        res = await adapter.get_result(agent_id, local_request_id)
    except PermissionError:
        raise HTTPException(404, "unknown or unauthorized operation")
    except NotImplementedError:
        raise HTTPException(501, "result retrieval not supported by provider")
    except Exception:
        raise HTTPException(500, "result retrieval failed")
    return res.model_dump()


@app.post("/v1/agents/{agent_id}/results/{local_request_id}/wait")
async def wait_operation_result(agent_id: str, local_request_id: str, body: dict = {}, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_result")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    timeout_s = int(body.get("timeout_s", 60))
    try:
        res = await adapter.wait_result(agent_id, local_request_id, timeout_s=timeout_s)
    except PermissionError:
        raise HTTPException(404, "unknown or unauthorized operation")
    except NotImplementedError:
        raise HTTPException(501, "result wait not supported by provider")
    except Exception:
        raise HTTPException(500, "result wait failed")
    return res.model_dump()


@app.get("/v1/agents/{agent_id}/messages")
async def get_messages(agent_id: str, conversation_id: Optional[str] = None, limit: int = 50, _=Depends(require_operator)):
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    hr = HistoryRequest(agent_id=agent_id, conversation_id=conversation_id, limit=limit)
    try:
        page = await adapter.history(hr)
    except NotImplementedError:
        raise HTTPException(501, "history not supported by provider")
    except Exception:
        raise HTTPException(500, "history failed")
    return page.model_dump()


@app.get("/v1/agents/{agent_id}/conversations")
async def list_conversations(agent_id: str, limit: int = 50, _=Depends(require_operator)):
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    cr = ConversationRequest(agent_id=agent_id, limit=limit)
    try:
        page = await adapter.conversations(cr)
    except NotImplementedError:
        raise HTTPException(501, "conversations not supported")
    except Exception:
        raise HTTPException(500, "conversations failed")
    return page.model_dump()


@app.post("/v1/agents/{agent_id}/conversations")
async def create_conversation(agent_id: str, body: dict = {}, _=Depends(require_operator)):
    raise HTTPException(501, "conversation creation not supported by default")


@app.get("/v1/agents/{agent_id}/events")
async def events(agent_id: str, _=Depends(require_operator)):
    raise HTTPException(501, "event streaming not supported by this provider/service")


@app.get("/v1/agents/{agent_id}/status")
async def status(agent_id: str, principal: AuthPrincipal = Depends(require_auth)):
    _enforce_agent_scope(principal, agent_id, "read_health")
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    h = await adapter.health(agent_id)
    return h.model_dump()


@app.post("/v1/agents/{agent_id}/cancel")
async def cancel(agent_id: str, body: dict = {}, _=Depends(require_operator)):
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    local_request_id = str(body.get("local_request_id") or "").strip()
    if not local_request_id:
        raise HTTPException(400, "local_request_id is required")
    adapter = get_adapter(ag.provider.value)
    try:
        res = await adapter.cancel_operation(agent_id, local_request_id)
    except PermissionError:
        raise HTTPException(404, "unknown or unauthorized operation")
    except NotImplementedError:
        raise HTTPException(501, "cancel not supported unless provider exposes native control")
    except Exception:
        raise HTTPException(500, "cancel failed")
    return res.model_dump()


@app.get("/v1/agents/{agent_id}/sessions")
async def list_agent_sessions(agent_id: str, conversation_id: Optional[str] = None, _=Depends(require_operator)):
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    if ag.provider == Provider.GEMINI_APPS_WEB:
        if conversation_id:
            worker = REGISTRY.get_gemini_web_worker(conversation_id)
            if worker is None or worker["account_id"] != ag.account_id or worker["agent_id"] != agent_id:
                raise HTTPException(404, "unknown or unauthorized session")
            return {"session": GeminiAppsWebAdapter._safe_worker_summary(worker)}
        workers = REGISTRY.list_gemini_web_workers(account_id=ag.account_id, agent_id=agent_id)
        return {"sessions": [GeminiAppsWebAdapter._safe_worker_summary(w) for w in workers]}
    if conversation_id:
        session = REGISTRY.get_interaction_session(conversation_id)
        if session is None or session["account_id"] != ag.account_id or session["agent_id"] != agent_id:
            raise HTTPException(404, "unknown or unauthorized session")
        return {"session": session}
    sessions = REGISTRY.list_interaction_sessions(account_id=ag.account_id, agent_id=agent_id)
    return {"sessions": sessions}


@app.post("/v1/agents/{agent_id}/native")
async def native_op(agent_id: str, body: dict, _=Depends(require_operator)):
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        raise HTTPException(404, "agent not found")
    adapter = get_adapter(ag.provider.value)
    req = NativeOperationRequest(agent_id=agent_id, operation=body.get("operation", ""), params=body.get("params", {}))
    try:
        res = await adapter.invoke_native(req)
    except NotImplementedError:
        raise HTTPException(501, "native operation not supported")
    except Exception:
        raise HTTPException(500, "native operation failed")
    return res.model_dump()


@app.post("/v1/callbacks/poke/{account_id}/mcp")
async def poke_mcp_callback(account_id: str, request: Request):
    """Account-scoped JSON-RPC 2.0 MCP callback receiver for bidirectional Poke replies."""
    auth = request.headers.get("authorization", "")
    scheme, _, token = auth.partition(" ")
    bearer = token.strip() if scheme.lower() == "bearer" else ""
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)
    if not isinstance(body, dict):
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}, status_code=400)
    poke_uid = request.headers.get("x-poke-user-id")
    status_code, resp = handle_poke_mcp_jsonrpc(REGISTRY, CREDS, account_id, bearer, body, poke_user_id=poke_uid)
    if status_code == 204 or resp is None:
        return JSONResponse({}, status_code=204)
    return JSONResponse(resp, status_code=status_code)


@app.get("/v1/operations/unresolved")
async def list_unresolved_ops(account_id: Optional[str] = None, agent_id: Optional[str] = None, _=Depends(require_operator)):
    ops = REGISTRY.list_unresolved_operations(account_id=account_id, agent_id=agent_id)
    return {"operations": ops}


@app.post("/v1/operations/{local_request_id}/abandon")
async def abandon_unresolved_op(local_request_id: str, body: dict = {}, _=Depends(require_operator)):
    reason = str(body.get("reason") or "operator_abandoned_local_observation")
    updated = REGISTRY.abandon_operation_local(local_request_id, reason=reason)
    if updated is None:
        raise HTTPException(404, "unresolved operation not found")
    return {
        "abandoned_local": True,
        "remote_cancelled": False,
        "operation": updated,
    }


@app.get("/.well-known/oauth-protected-resource")
async def oauth_protected_resource():
    return spark_oauth_protected_resource_metadata(_canonical_public_origin())


@app.get("/.well-known/oauth-authorization-server")
async def oauth_authorization_server():
    return spark_oauth_authorization_server_metadata(_canonical_public_origin())


@app.post("/v1/oauth/spark/register")
async def spark_oauth_register(request: Request):
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "invalid_request"}, status_code=400)
    source_ip = request.client.host if request.client else "unknown"
    st, resp = register_spark_oauth_client(
        REGISTRY,
        body if isinstance(body, dict) else {},
        publication_id="default",
        source_key=source_ip,
    )
    return JSONResponse(resp, status_code=st)


@app.get("/v1/oauth/spark/authorize")
async def spark_oauth_authorize_get(request: Request):
    q = dict(request.query_params)
    st, body, _nonce = render_spark_consent_page(
        REGISTRY,
        public_base_url=_canonical_public_origin(),
        client_id=q.get("client_id", ""),
        redirect_uri=q.get("redirect_uri", ""),
        response_type=q.get("response_type", ""),
        code_challenge=q.get("code_challenge", ""),
        code_challenge_method=q.get("code_challenge_method", ""),
        state=q.get("state", ""),
        resource=q.get("resource"),
        scope=q.get("scope"),
    )
    if st == 200:
        return HTMLResponse(body, status_code=200)
    return JSONResponse(json.loads(body), status_code=st)


@app.post("/v1/oauth/spark/authorize")
async def spark_oauth_authorize_post(request: Request):
    raw_form = await request.form()
    form = {k: str(v) for k, v in raw_form.items()}
    st, resp = submit_spark_consent(
        REGISTRY,
        CREDS,
        public_base_url=_canonical_public_origin(),
        consent_nonce=form.get("consent_nonce", ""),
        account_id=form.get("account_id", ""),
        approval_code=form.get("approval_code", ""),
        decision=form.get("decision", "approve"),
    )
    if st == 302:
        return RedirectResponse(url=resp["location"], status_code=302)
    return JSONResponse(resp, status_code=st)


@app.post("/v1/oauth/spark/token")
async def spark_oauth_token(request: Request):
    ct = request.headers.get("content-type", "")
    if "application/json" in ct:
        data = await request.json()
        form = {k: str(v) for k, v in (data.items() if isinstance(data, dict) else [])}
    else:
        raw_form = await request.form()
        form = {k: str(v) for k, v in raw_form.items()}
    st, resp = exchange_spark_oauth_token(
        REGISTRY,
        form,
        public_base_url=_canonical_public_origin(),
        authorization_header=request.headers.get("authorization"),
    )
    return JSONResponse(resp, status_code=st)


@app.post("/v1/oauth/spark/revoke")
async def spark_oauth_revoke(request: Request):
    ct = request.headers.get("content-type", "")
    if "application/json" in ct:
        data = await request.json()
        tok = str(data.get("token", "")) if isinstance(data, dict) else ""
    else:
        raw_form = await request.form()
        tok = str(raw_form.get("token", ""))
    REGISTRY.revoke_oauth_token(tok, time.time())
    return JSONResponse({"revoked": True}, status_code=200)


@app.post("/v1/callbacks/spark/{account_id}/mcp")
async def spark_mcp_callback(account_id: str, request: Request):
    """Account-scoped StreamableHTTP JSON-RPC 2.0 MCP Custom Connected App for Gemini Spark."""
    auth = request.headers.get("authorization", "")
    scheme, _, token = auth.partition(" ")
    bearer = token.strip() if scheme.lower() == "bearer" else ""
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)
    if not isinstance(body, dict):
        return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}, status_code=400)
    origin = _canonical_public_origin()
    status_code, resp = handle_spark_mcp_jsonrpc(REGISTRY, CREDS, account_id, bearer, body, public_base_url=origin)
    headers = (
        {"WWW-Authenticate": f'Bearer resource_metadata="{origin}/.well-known/oauth-protected-resource"'}
        if status_code == 401
        else None
    )
    if status_code == 204 or resp is None:
        return JSONResponse({}, status_code=204)
    return JSONResponse(resp, status_code=status_code, headers=headers)


@app.get("/v1/approvals")
async def approvals(_=Depends(require_operator)):
    raise HTTPException(501, "approvals not implemented")


@app.post("/v1/approvals/{approval_id}/respond")
async def respond_approval(approval_id: str, body: dict, _=Depends(require_operator)):
    raise HTTPException(501, "approvals not implemented")
