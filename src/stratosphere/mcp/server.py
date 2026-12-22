"""MCP server exposing Stratosphere control tools."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

try:
    from mcp.server.mcpserver import MCPServer as _MCPServer
except ImportError:
    from mcp.server.fastmcp import FastMCP as _MCPServer

from ..adapters.gemini_apps_web import GeminiAppsWebAdapter
from ..adapters.gemini_spark import GeminiSparkAdapter
from ..adapters.google_genai_interactions import GoogleGenAIInteractionsAdapter
from ..adapters.hark import HarkAdapter
from ..adapters.instinct import InstinctAdapter
from ..adapters.meta_muse import MuseAdapter
from ..adapters.openai_dots import DotsAdapter
from ..adapters.poke import PokeAdapter
from ..adapters.stubs import StubAdapter
from ..credentials import CredentialStore
from ..models import AuthRequest, ConversationRequest, HistoryRequest, Provider, SendRequest
from ..registry import Registry


def _default_registry() -> Registry:
    db_env = os.environ.get("STRATOSPHERE_DB_PATH")
    return Registry(db_path=Path(db_env)) if db_env else Registry()


def _default_creds() -> CredentialStore:
    sec_env = os.environ.get("STRATOSPHERE_SECRETS_DIR")
    return CredentialStore(store_dir=Path(sec_env)) if sec_env else CredentialStore()


REGISTRY = _default_registry()
CREDS = _default_creds()


def _adapters(registry: Registry | None = None, creds: CredentialStore | None = None):
    reg = registry if registry is not None else REGISTRY
    cr = creds if creds is not None else CREDS
    return {
        "openai-dots": DotsAdapter(reg, cr),
        "meta-muse": MuseAdapter(reg, cr),
        "poke": PokeAdapter(reg, cr),
        "hark": HarkAdapter(reg, cr),
        "fasho": StubAdapter(Provider.FASHO, reg, cr),
        "gemini-spark": GeminiSparkAdapter(reg, cr),
        "instinct": InstinctAdapter(reg, cr),
        "google-genai-interactions": GoogleGenAIInteractionsAdapter(reg, cr),
        "gemini-apps-web": GeminiAppsWebAdapter(reg, cr),
    }


mcp = _MCPServer("stratosphere")


@mcp.tool()
def list_accounts(provider: str = "") -> str:
    prov = Provider(provider) if provider else None
    accs = REGISTRY.list_accounts(prov)
    out = []
    for a in accs:
        d = a.model_dump()
        d["credential_ref"] = None
        out.append(d)
    return json.dumps(out, default=str)


@mcp.tool()
def verify_account(account_id: str, run_challenge: bool = False, timeout_s: int = 30) -> str:
    acc = REGISTRY.get_account(account_id)
    if not acc:
        return json.dumps({"error_code": "account_not_found", "error": "account not found"})
    adapter = _adapters().get(acc.provider.value)
    try:
        res = asyncio.run(adapter.verify_account(account_id, run_challenge=run_challenge, challenge_timeout_s=timeout_s))
    except NotImplementedError:
        return json.dumps({"error_code": "unsupported", "error": "verification not supported"})
    return json.dumps(res.model_dump(), default=str)


@mcp.tool()
def list_agents(account_id: str = "") -> str:
    ags = REGISTRY.list_agents(account_id or None)
    return json.dumps([a.model_dump() for a in ags], default=str)


@mcp.tool()
def inspect_agent(agent_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    caps = asyncio.run(adapter.capabilities(agent_id))
    health = asyncio.run(adapter.health(agent_id))
    return json.dumps({"agent": ag.model_dump(), "capabilities": caps.model_dump(), "health": health.model_dump()}, default=str)


@mcp.tool()
def get_capabilities(agent_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    caps = asyncio.run(adapter.capabilities(agent_id))
    return json.dumps(caps.model_dump(), default=str)


@mcp.tool()
def send_message(
    agent_id: str,
    content: str,
    conversation_id: str = "",
    target_local_request_id: str = "",
    channel: str = "",
    correlation_id: str = "",
    idempotency_key: str = "",
    wait: bool = False,
    timeout_s: int = 60,
) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    req = SendRequest(
        agent_id=agent_id,
        content=content,
        conversation_id=conversation_id or None,
        target_local_request_id=target_local_request_id or None,
        channel=channel or None,
        correlation_id=correlation_id or None,
        idempotency_key=idempotency_key or None,
        wait=wait,
        timeout_s=timeout_s,
    )
    receipt = asyncio.run(adapter.send(req))
    return json.dumps(receipt.model_dump(), default=str)


@mcp.tool()
def get_result(agent_id: str, local_request_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    try:
        res = asyncio.run(adapter.get_result(agent_id, local_request_id))
    except PermissionError:
        return json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"})
    except NotImplementedError:
        return json.dumps({"error_code": "unsupported", "error": "result retrieval not supported"})
    return json.dumps(res.model_dump(), default=str)


@mcp.tool()
def wait_result(agent_id: str, local_request_id: str, timeout_s: int = 60) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    try:
        res = asyncio.run(adapter.wait_result(agent_id, local_request_id, timeout_s=timeout_s))
    except PermissionError:
        return json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"})
    except NotImplementedError:
        return json.dumps({"error_code": "unsupported", "error": "wait not supported"})
    return json.dumps(res.model_dump(), default=str)


@mcp.tool()
def get_messages(agent_id: str, conversation_id: str = "", limit: int = 50) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    req = HistoryRequest(agent_id=agent_id, conversation_id=conversation_id or None, limit=limit)
    try:
        page = asyncio.run(adapter.history(req))
    except Exception:
        return json.dumps({"error_code": "operation_failed", "error": "operation failed"})
    return json.dumps(page.model_dump(), default=str)


@mcp.tool()
def list_conversations(agent_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    req = ConversationRequest(agent_id=agent_id)
    try:
        page = asyncio.run(adapter.conversations(req))
    except Exception:
        return json.dumps({"error_code": "operation_failed", "error": "operation failed"})
    return json.dumps(page.model_dump(), default=str)


@mcp.tool()
def list_unresolved_operations(account_id: str = "", agent_id: str = "") -> str:
    ops = REGISTRY.list_unresolved_operations(account_id=account_id or None, agent_id=agent_id or None)
    return json.dumps(ops, default=str)


@mcp.tool()
def abandon_operation_local(local_request_id: str, reason: str = "operator_abandoned_local_observation") -> str:
    updated = REGISTRY.abandon_operation_local(local_request_id, reason=reason)
    if not updated:
        return json.dumps({"error_code": "not_found", "error": "unresolved operation not found"})
    return json.dumps({"abandoned_local": True, "remote_cancelled": False, "operation": updated}, default=str)


@mcp.tool()
def cancel_operation(agent_id: str, local_request_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    try:
        res = asyncio.run(adapter.cancel_operation(agent_id, local_request_id))
    except PermissionError:
        return json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"})
    except NotImplementedError:
        return json.dumps({"error_code": "unsupported", "error": "cancel not supported"})
    return json.dumps(res.model_dump(), default=str)


@mcp.tool()
def inspect_sessions(agent_id: str, conversation_id: str = "") -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    if ag.provider == Provider.GEMINI_APPS_WEB:
        if conversation_id:
            worker = REGISTRY.get_gemini_web_worker(conversation_id)
            if worker is None or worker["account_id"] != ag.account_id or worker["agent_id"] != agent_id:
                return json.dumps({"error_code": "unauthorized_session", "error": "unknown or unauthorized session"})
            return json.dumps({"session": GeminiAppsWebAdapter._safe_worker_summary(worker)}, default=str)
        workers = REGISTRY.list_gemini_web_workers(account_id=ag.account_id, agent_id=agent_id)
        return json.dumps({"sessions": [GeminiAppsWebAdapter._safe_worker_summary(w) for w in workers]}, default=str)
    if conversation_id:
        session = REGISTRY.get_interaction_session(conversation_id)
        if session is None or session["account_id"] != ag.account_id or session["agent_id"] != agent_id:
            return json.dumps({"error_code": "unauthorized_session", "error": "unknown or unauthorized session"})
        return json.dumps({"session": session}, default=str)
    sessions = REGISTRY.list_interaction_sessions(account_id=ag.account_id, agent_id=agent_id)
    return json.dumps({"sessions": sessions}, default=str)


@mcp.tool()
def get_agent_status(agent_id: str) -> str:
    ag = REGISTRY.get_agent(agent_id)
    if not ag:
        return json.dumps({"error_code": "agent_not_found", "error": "not found"})
    adapter = _adapters().get(ag.provider.value)
    h = asyncio.run(adapter.health(agent_id))
    return json.dumps(h.model_dump(), default=str)


def main():
    mcp.run()


if __name__ == "__main__":
    main()
