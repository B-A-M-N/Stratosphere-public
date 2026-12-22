"""CLI for Stratosphere."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import shutil
import sys
from typing import Optional

import typer

from ..adapters.gemini_apps_web import GeminiAppsWebAdapter
from ..adapters.gemini_spark import GeminiSparkAdapter
from ..adapters.google_genai_interactions import DEFAULT_MANAGED_AGENT, GoogleGenAIInteractionsAdapter
from ..adapters.hark import HarkAdapter
from ..adapters.instinct import InstinctAdapter
from ..adapters.meta_muse import MuseAdapter, _default_muse_binary
from ..adapters.openai_dots import DotsAdapter
from ..adapters.poke import PokeAdapter
from ..adapters.stubs import StubAdapter
from ..credentials import CredentialStore
from ..enrollment import (
    ALLOWED_DOTS_INSTANCES,
    QUALIFIABLE_KEYS,
    AmbiguousTargetError,
    TargetNotFoundError,
    build_adapters,
    disconnect_account,
    enroll_dot_from_bridge,
    inspect_all_connections,
    is_beeper_api_reachable,
    provision_poke_callback_info,
    provision_spark_approval_code,
    read_service_env,
    reload_systemd_services,
    resolve_account_target,
    resolve_agent_target,
    state_root_dir,
    summarize_connection_counts,
    sync_trusted_bridges_json,
    systemd_service_state,
)
from ..models import (
    AuthRequest,
    ConversationRequest,
    HistoryRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VERIFIED_DISPATCH_STATES,
    VerificationState,
)
from ..onboarding import run_setup
from ..registry import Registry

app = typer.Typer(name="stratosphere", help="Unified remote control for hosted personal agents.")


def _get_store() -> tuple[Registry, CredentialStore]:
    db_env = os.environ.get("STRATOSPHERE_DB_PATH")
    sec_env = os.environ.get("STRATOSPHERE_SECRETS_DIR")
    reg = Registry(db_path=Path(db_env)) if db_env else Registry()
    creds = CredentialStore(store_dir=Path(sec_env)) if sec_env else CredentialStore()
    return reg, creds


def _adapters(reg: Registry, creds: CredentialStore):
    return {
        "openai-dots": DotsAdapter(reg, creds),
        "meta-muse": MuseAdapter(reg, creds),
        "poke": PokeAdapter(reg, creds),
        "hark": HarkAdapter(reg, creds),
        "fasho": StubAdapter(Provider.FASHO, reg, creds),
        "gemini-spark": GeminiSparkAdapter(reg, creds),
        "instinct": InstinctAdapter(reg, creds),
        "google-genai-interactions": GoogleGenAIInteractionsAdapter(reg, creds),
        "gemini-apps-web": GeminiAppsWebAdapter(reg, creds),
    }


def _redact_account_dict(d: dict) -> dict:
    out = dict(d)
    out["credential_ref"] = None
    return out


def _dots_bridge_binary() -> Optional[str]:
    repo_venv = Path(__file__).resolve().parents[3] / ".venv-dots-bridge" / "bin" / "dots-bridge"
    if repo_venv.is_file() and os.access(repo_venv, os.X_OK):
        return str(repo_venv)
    return shutil.which("dots-bridge")


@app.command("accounts")
def accounts_list(provider: Optional[str] = None, json_out: bool = typer.Option(False, "--json")):
    reg, _ = _get_store()
    try:
        prov = Provider(provider) if provider else None
        accs = reg.list_accounts(prov)
        data = [_redact_account_dict(a.model_dump()) for a in accs]
        if json_out:
            typer.echo(json.dumps(data, indent=2, default=str))
        else:
            for a in accs:
                typer.echo(
                    f"{a.account_id}  {a.provider.value}  alias={a.alias}  status={a.verification_status}  binding={a.binding_id}"
                )
    finally:
        reg.close()


@app.command("login")
def login(
    provider: str,
    alias: str = typer.Option(..., "--alias"),
    json_out: bool = typer.Option(False, "--json"),
    credentials_file: Optional[str] = typer.Option(None, "--credentials-file"),
    interactive: bool = typer.Option(False, "--interactive", help="Prompt interactively with hidden secret input (avoids shell history)"),
):
    reg, creds_store = _get_store()
    try:
        adapter = _adapters(reg, creds_store).get(provider)
        if not adapter:
            typer.echo(json.dumps({"error_code": "unknown_provider", "error": f"unknown provider {provider}"}) if json_out else f"unknown provider {provider}", err=True)
            raise typer.Exit(1)
        creds = {}
        if credentials_file:
            creds = json.loads(Path(credentials_file).read_text(encoding="utf-8"))
        elif interactive:
            if provider == "poke":
                creds["api_key"] = typer.prompt("Poke V2 API key", hide_input=True).strip()
                creds["callback_enabled"] = True
            elif provider in ("hark", "instinct"):
                creds["beeper_token"] = typer.prompt("Beeper Desktop API Bearer token", hide_input=True).strip()
                creds["chat_id"] = typer.prompt("Beeper chatID").strip()
                creds["expected_sender_id"] = typer.prompt("Expected agent senderID").strip()
            elif provider == "meta-muse":
                creds["muse_profile"] = typer.prompt("Muse profile name", default="primary").strip()
            elif provider == "gemini-spark":
                creds = {}
            elif provider == "google-genai-interactions":
                creds["api_key"] = typer.prompt("Google GenAI API key", hide_input=True).strip()
                creds["agent"] = typer.prompt("Managed agent identifier", default=DEFAULT_MANAGED_AGENT).strip()
            elif provider == "gemini-apps-web":
                creds["profile_ref"] = typer.prompt("Dedicated Chrome profile name", default=alias).strip()
                creds["opt_in_enabled"] = False
            else:
                typer.echo(f"Interactive prompt not configured for {provider}; use --credentials-file", err=True)
                raise typer.Exit(1)
        elif not sys.stdin.isatty():
            raw = sys.stdin.read().strip()
            if raw:
                creds = json.loads(raw)
        if provider == "poke" and not creds.get("api_key"):
            creds["api_key"] = os.environ.get("POKE_API_KEY", "")
        if provider == "google-genai-interactions" and not creds.get("api_key"):
            creds["api_key"] = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY") or ""
        req = AuthRequest(provider=Provider(provider), alias=alias, credentials=creds)
        res = asyncio.run(adapter.authenticate(req))
        payload = res.model_dump()
        if payload.get("identity"):
            payload["identity"] = _redact_account_dict(payload["identity"])
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
            if not res.success:
                raise typer.Exit(1)
        else:
            if res.success:
                typer.echo(f"enrolled {res.account_id} ({provider}) verified={res.verified}")
                if res.interaction_hint:
                    typer.echo(f"hint: {res.interaction_hint}")
            else:
                typer.echo(f"failed: {res.error}", err=True)
                if res.interaction_hint:
                    typer.echo(f"hint: {res.interaction_hint}", err=True)
                raise typer.Exit(1)
    finally:
        reg.close()


def _resolve_agent_or_exit(reg: Registry, target: str, json_out: bool):
    try:
        return resolve_agent_target(reg, target)
    except AmbiguousTargetError as exc:
        if json_out:
            typer.echo(json.dumps({"error_code": exc.code, "error": exc.message}, indent=2))
        else:
            typer.echo(exc.message, err=True)
        raise typer.Exit(1)
    except TargetNotFoundError as exc:
        if json_out:
            typer.echo(json.dumps({"error_code": "agent_not_found", "error": exc.message}, indent=2))
        else:
            typer.echo("agent not found", err=True)
        raise typer.Exit(1)


def _resolve_account_or_exit(reg: Registry, target: str, json_out: bool):
    try:
        return resolve_account_target(reg, target)
    except AmbiguousTargetError as exc:
        if json_out:
            typer.echo(json.dumps({"error_code": exc.code, "error": exc.message}, indent=2))
        else:
            typer.echo(exc.message, err=True)
        raise typer.Exit(1)
    except TargetNotFoundError as exc:
        if json_out:
            typer.echo(json.dumps({"error_code": "account_not_found", "error": exc.message}, indent=2))
        else:
            typer.echo("account not found", err=True)
        raise typer.Exit(1)


@app.callback(invoke_without_command=True)
def main_callback(ctx: typer.Context):
    """Stratosphere — personal agent connection manager & remote control."""
    if ctx.invoked_subcommand is not None:
        return
    reg, creds_store = _get_store()
    try:
        if sys.stdin.isatty():
            run_setup(reg, creds_store)
        else:
            rows = inspect_all_connections(reg, creds_store)
            qualified, total = summarize_connection_counts(rows)
            typer.echo("=== Stratosphere Status ===")
            for r in rows:
                alias_part = f" [{r.alias}]" if r.alias and r.alias != r.key else ""
                typer.echo(f"  {r.label:<28} ({r.key:<16})  {r.state}{alias_part}")
            typer.echo(f"\n  {qualified}/{total} connections qualified · Fasho awaiting product identification")
            typer.echo("  Run 'stratosphere setup' in an interactive terminal to connect agents.")
    finally:
        reg.close()


@app.command("setup")
def setup_cmd(
    target: Optional[str] = typer.Argument(None, help="Optional target: muse, dot-personal, dot-business-1, dot-business-2, poke, hark, instinct, spark, antigravity, gemini-web, ingress"),
    resume: bool = typer.Option(False, "--resume", help="Resume the last interrupted setup flow"),
    alias: Optional[str] = typer.Option(None, "--alias", help="Explicit account alias (e.g. spark-personal, spark-business)"),
    add: bool = typer.Option(False, "--add", help="Add a new independent account instead of managing an existing one"),
):
    """Guided onboarding and connection setup wizard for Stratosphere."""
    reg, creds_store = _get_store()
    try:
        res = run_setup(reg, creds_store, target=target, resume=resume, alias=alias, add=add)
        if res is not None and res.outcome in ("failed", "blocked"):
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("disconnect")
def disconnect_cmd(
    target: str = typer.Argument(..., help="Account alias (e.g. muse, poke, dot-personal) or internal account_id"),
    yes: bool = typer.Option(False, "--yes", help="Confirm disconnecting without interactive prompt"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Explicitly disconnect a local account binding and remove local credentials/tokens (STS-UX-R2-008)."""
    reg, creds_store = _get_store()
    try:
        acc = _resolve_account_or_exit(reg, target, json_out)
        if not yes:
            if not typer.confirm(
                f"Disconnect local binding for {acc.alias or acc.account_id} ({acc.provider.value})? "
                "Local credentials and Stratosphere tokens will be removed (remote provider authorization must be revoked separately).",
                default=False,
            ):
                typer.echo("Cancelled.")
                raise typer.Exit(1)
        info = disconnect_account(reg, creds_store, acc.account_id)
        if json_out:
            typer.echo(json.dumps(info, indent=2))
        else:
            typer.echo(f"Disconnected local binding: {info['alias'] or info['account_id']} ({info['provider']})")
            typer.echo(f"Note: {info['note']}")
    finally:
        reg.close()


@app.command("verify")
def verify(
    account_id: str = typer.Argument(..., help="Account alias (e.g. muse, poke, dot-personal) or internal account_id"),
    challenge: bool = typer.Option(False, "--challenge", help="Run harmless correlated qualification challenge"),
    timeout: int = typer.Option(30, "--timeout"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, creds_store = _get_store()
    try:
        acc = _resolve_account_or_exit(reg, account_id, json_out)
        adapter = _adapters(reg, creds_store).get(acc.provider.value)
        try:
            res = asyncio.run(adapter.verify_account(acc.account_id, run_challenge=challenge, challenge_timeout_s=timeout))
        except NotImplementedError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unsupported", "error": "verification not supported"}, indent=2))
            else:
                typer.echo("verification not supported for this provider", err=True)
            raise typer.Exit(2)
        if json_out:
            typer.echo(json.dumps(res.model_dump(), indent=2, default=str))
        else:
            typer.echo(f"{res.account_id} ({acc.alias or acc.provider.value})  status={res.verification_status}  verified={res.verified}")
            if res.error_message:
                typer.echo(f"detail: {res.error_message}", err=True)
        if not res.verified:
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("agents")
def agents_list(account: Optional[str] = typer.Option(None, "--account"), json_out: bool = typer.Option(False, "--json")):
    reg, _ = _get_store()
    try:
        ags = reg.list_agents(account)
        if json_out:
            typer.echo(json.dumps([a.model_dump() for a in ags], indent=2, default=str))
        else:
            for a in ags:
                typer.echo(f"{a.agent_id}  {a.provider.value}  account={a.account_id}  name={a.display_name}")
    finally:
        reg.close()


@app.command("inspect")
def inspect(agent_id: str, json_out: bool = typer.Option(False, "--json")):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        caps = asyncio.run(adapter.capabilities(ag.agent_id))
        health = asyncio.run(adapter.health(ag.agent_id))
        data = {"agent": ag.model_dump(), "capabilities": caps.model_dump(), "health": health.model_dump()}
        if json_out:
            typer.echo(json.dumps(data, indent=2, default=str))
        else:
            typer.echo(f"Agent: {ag.agent_id} ({ag.provider.value}) account={ag.account_id}")
            typer.echo(f"Health: {health.status} connected={health.connected}")
            for c in caps.capabilities:
                typer.echo(f"  {c.name}: {c.support.value} ({c.qualification.value})")
    finally:
        reg.close()


@app.command("send")
def send(
    agent_id: str = typer.Argument(..., help="Agent alias (e.g. muse, dot-personal, poke) or internal agent_id"),
    message: str = typer.Argument(..., help="Message content to send"),
    conversation: Optional[str] = typer.Option(None, "--conversation"),
    target_local_request_id: Optional[str] = typer.Option(None, "--target-local-request-id"),
    channel: Optional[str] = typer.Option(None, "--channel"),
    correlation_id: Optional[str] = typer.Option(None, "--correlation-id"),
    idempotency_key: Optional[str] = typer.Option(None, "--idempotency-key"),
    wait: bool = typer.Option(False, "--wait"),
    timeout: int = typer.Option(60, "--timeout"),
    override_unresolved: bool = typer.Option(False, "--override-unresolved", help="Explicitly authorize sending despite an unresolved prior operation"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        req = SendRequest(
            agent_id=ag.agent_id,
            content=message,
            conversation_id=conversation,
            target_local_request_id=target_local_request_id,
            channel=channel,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
            wait=wait,
            timeout_s=timeout,
            allow_override_unresolved=override_unresolved,
        )
        receipt = asyncio.run(adapter.send(req))
        if json_out:
            typer.echo(json.dumps(receipt.model_dump(), indent=2, default=str))
        else:
            typer.echo(
                f"{receipt.status}: {receipt.local_request_id} bridge_req={receipt.bridge_request_id} native={receipt.native_message_id}"
            )
            if receipt.reply:
                typer.echo(f"reply: {receipt.reply}")
            if receipt.error_message:
                typer.echo(f"error ({receipt.error_code}): {receipt.error_message}", err=True)
        if not receipt.accepted:
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("result")
def result(agent_id: str, local_request_id: str, json_out: bool = typer.Option(False, "--json")):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        try:
            res = asyncio.run(adapter.get_result(ag.agent_id, local_request_id))
        except PermissionError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"}, indent=2))
            else:
                typer.echo("unknown or unauthorized operation", err=True)
            raise typer.Exit(1)
        except NotImplementedError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unsupported", "error": "result retrieval not supported"}, indent=2))
            else:
                typer.echo("result retrieval not supported", err=True)
            raise typer.Exit(2)
        if json_out:
            typer.echo(json.dumps(res.model_dump(), indent=2, default=str))
        else:
            typer.echo(f"{res.local_request_id}  status={res.status}  delivery={res.delivery_status}  reply_status={res.reply_status}")
            if res.reply:
                typer.echo(res.reply)
        if res.error_code:
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("wait")
def wait_cmd(
    agent_id: str,
    local_request_id: str,
    timeout: int = typer.Option(60, "--timeout"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        try:
            res = asyncio.run(adapter.wait_result(ag.agent_id, local_request_id, timeout_s=timeout))
        except PermissionError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"}, indent=2))
            else:
                typer.echo("unknown or unauthorized operation", err=True)
            raise typer.Exit(1)
        except NotImplementedError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unsupported", "error": "wait not supported"}, indent=2))
            else:
                typer.echo("wait not supported for this provider", err=True)
            raise typer.Exit(2)
        if json_out:
            typer.echo(json.dumps(res.model_dump(), indent=2, default=str))
        else:
            typer.echo(f"{res.local_request_id}  status={res.status}")
            if res.reply:
                typer.echo(res.reply)
        if res.status != OperationStatus.RESPONSE_RECEIVED.value:
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("cancel")
def cancel_cmd(
    agent_id: str = typer.Argument(..., help="Agent alias or internal agent_id"),
    local_request_id: str = typer.Argument(..., help="Local operation ID to cancel"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Cancel an eligible remote background interaction."""
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        try:
            res = asyncio.run(adapter.cancel_operation(ag.agent_id, local_request_id))
        except PermissionError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unauthorized_operation", "error": "unknown or unauthorized operation"}, indent=2))
            else:
                typer.echo("unknown or unauthorized operation", err=True)
            raise typer.Exit(1)
        except NotImplementedError:
            if json_out:
                typer.echo(json.dumps({"error_code": "unsupported", "error": "cancel not supported"}, indent=2))
            else:
                typer.echo("cancel not supported for this provider", err=True)
            raise typer.Exit(2)
        if json_out:
            typer.echo(json.dumps(res.model_dump(), indent=2, default=str))
        else:
            typer.echo(f"{res.local_request_id}  status={res.status}  remote_status={res.remote_status}")
        if res.error_code:
            raise typer.Exit(1)
    finally:
        reg.close()


@app.command("sessions")
def sessions_cmd(
    agent_id: str = typer.Argument(..., help="Agent alias or internal agent_id"),
    conversation: Optional[str] = typer.Option(None, "--conversation"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Inspect durable remote environment and interaction references for an agent (no credentials)."""
    reg, _ = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        if ag.provider == Provider.GEMINI_APPS_WEB:
            if conversation:
                worker = reg.get_gemini_web_worker(conversation)
                if worker is None or worker["account_id"] != ag.account_id or worker["agent_id"] != ag.agent_id:
                    if json_out:
                        typer.echo(json.dumps({"error_code": "unauthorized_session", "error": "unknown or unauthorized session"}, indent=2))
                    else:
                        typer.echo("unknown or unauthorized session", err=True)
                    raise typer.Exit(1)
                payload = {"session": GeminiAppsWebAdapter._safe_worker_summary(worker)}
            else:
                workers = reg.list_gemini_web_workers(account_id=ag.account_id, agent_id=ag.agent_id)
                payload = {"sessions": [GeminiAppsWebAdapter._safe_worker_summary(w) for w in workers]}
        elif conversation:
            sess = reg.get_interaction_session(conversation)
            if sess is None or sess["account_id"] != ag.account_id or sess["agent_id"] != ag.agent_id:
                if json_out:
                    typer.echo(json.dumps({"error_code": "unauthorized_session", "error": "unknown or unauthorized session"}, indent=2))
                else:
                    typer.echo("unknown or unauthorized session", err=True)
                raise typer.Exit(1)
            payload = {"session": sess}
        else:
            payload = {"sessions": reg.list_interaction_sessions(account_id=ag.account_id, agent_id=ag.agent_id)}
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            items = [payload["session"]] if "session" in payload else payload["sessions"]
            for s in items:
                typer.echo(
                    f"{s['conversation_id']}  agent={s['google_agent_id']}  env={s.get('environment_id')}  "
                    f"last_completed={s.get('last_completed_interaction_id')}  status={s.get('last_status')}"
                )
    finally:
        reg.close()


@app.command("history")
def history(
    agent_id: str,
    conversation: Optional[str] = typer.Option(None, "--conversation"),
    limit: int = typer.Option(50, "--limit"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        req = HistoryRequest(agent_id=ag.agent_id, conversation_id=conversation, limit=limit)
        try:
            page = asyncio.run(adapter.history(req))
        except NotImplementedError:
            typer.echo("history not supported", err=True)
            raise typer.Exit(2)
        except Exception as e:
            typer.echo(str(e), err=True)
            raise typer.Exit(1)
        if json_out:
            typer.echo(json.dumps(page.model_dump(), indent=2, default=str))
        else:
            for m in page.messages:
                typer.echo(f"[{m.role}] {m.content[:200]}")
    finally:
        reg.close()


@app.command("conversations")
def conversations_list(agent_id: str, json_out: bool = typer.Option(False, "--json")):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        req = ConversationRequest(agent_id=ag.agent_id)
        try:
            page = asyncio.run(adapter.conversations(req))
        except NotImplementedError:
            typer.echo("conversations not supported", err=True)
            raise typer.Exit(2)
        except Exception as e:
            typer.echo(str(e), err=True)
            raise typer.Exit(1)
        if json_out:
            typer.echo(json.dumps(page.model_dump(), indent=2, default=str))
        else:
            for c in page.conversations:
                typer.echo(f"{c.conversation_id}  {c.title}")
    finally:
        reg.close()


@app.command("status")
def status(
    agent_id: Optional[str] = typer.Argument(None, help="Optional alias or agent_id; omit to summarize all connections"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, creds_store = _get_store()
    try:
        if agent_id is None:
            rows = inspect_all_connections(reg, creds_store)
            qualified, total = summarize_connection_counts(rows)
            if json_out:
                typer.echo(
                    json.dumps(
                        {
                            "qualified": qualified,
                            "total": total,
                            "connections": [
                                {
                                    "key": r.key,
                                    "label": r.label,
                                    "provider": r.provider,
                                    "state": r.state,
                                    "alias": r.alias,
                                    "account_id": r.account_id,
                                    "agent_id": r.agent_id,
                                    "next_action": r.next_action,
                                }
                                for r in rows
                            ],
                        },
                        indent=2,
                        default=str,
                    )
                )
            else:
                typer.echo("=== Stratosphere Status ===")
                for r in rows:
                    alias_part = f" [{r.alias}]" if r.alias and r.alias != r.key else ""
                    typer.echo(f"  {r.label:<28} ({r.key:<16})  {r.state}{alias_part}")
                typer.echo(f"\n  {qualified}/{total} connections qualified · Fasho awaiting product identification")
                typer.echo("  Run 'stratosphere setup' to connect or qualify agents.")
            return

        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        h = asyncio.run(adapter.health(ag.agent_id))
        if json_out:
            typer.echo(json.dumps(h.model_dump(), indent=2, default=str))
        else:
            typer.echo(f"{ag.display_name or ag.agent_id} ({ag.provider.value}): {h.status} connected={h.connected}")
    finally:
        reg.close()


@app.command("capabilities")
def capabilities(agent_id: str, json_out: bool = typer.Option(False, "--json")):
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, agent_id, json_out)
        adapter = _adapters(reg, creds_store).get(ag.provider.value)
        caps = asyncio.run(adapter.capabilities(ag.agent_id))
        if json_out:
            typer.echo(json.dumps(caps.model_dump(), indent=2, default=str))
        else:
            for c in caps.capabilities:
                typer.echo(f"{c.name}: {c.support.value} ({c.qualification.value})")
    finally:
        reg.close()


@app.command("chat")
def chat_cmd(
    target: str = typer.Argument(..., help="Agent alias (e.g. muse, dot-personal, poke) or internal agent_id"),
    conversation: Optional[str] = typer.Option(None, "--conversation"),
    timeout: int = typer.Option(60, "--timeout"),
):
    """Minimal interactive terminal conversation with an enrolled personal agent (STS-UX-011)."""
    reg, creds_store = _get_store()
    try:
        ag = _resolve_agent_or_exit(reg, target, json_out=False)
        acc = reg.get_account(ag.account_id)
        conv_map: dict[str, Optional[str]] = {ag.agent_id: conversation}
        adapters_map = _adapters(reg, creds_store)

        def _banner(cur_ag, cur_acc) -> None:
            typer.echo(f"\nConnected to {cur_acc.alias if cur_acc and cur_acc.alias else cur_ag.agent_id} ({cur_ag.provider.value})")
            typer.echo("Commands: /switch <alias>, /history, /quit. Use triple quotes (\"\"\") for multiline prompts.")

        _banner(ag, acc)
        while True:
            label = (acc.alias if acc and acc.alias else ag.agent_id)
            try:
                line = input(f"{label}> ")
            except (EOFError, KeyboardInterrupt):
                typer.echo("")
                break
            stripped = line.strip()
            if not stripped:
                continue
            if stripped in ("/quit", "/exit", "quit", "exit"):
                break
            if stripped.startswith("/switch "):
                new_target = stripped.split(" ", 1)[1].strip()
                try:
                    ag = resolve_agent_target(reg, new_target)
                    acc = reg.get_account(ag.account_id)
                    conv_map.setdefault(ag.agent_id, None)
                    _banner(ag, acc)
                except Exception as exc:
                    typer.echo(f"Switch failed: {exc}", err=True)
                continue
            if stripped == "/history":
                adapter = adapters_map[ag.provider.value]
                try:
                    page = asyncio.run(adapter.history(HistoryRequest(agent_id=ag.agent_id, conversation_id=conv_map.get(ag.agent_id), limit=10)))
                    for m in page.messages:
                        typer.echo(f"  [{m.role}] {m.content}")
                except NotImplementedError:
                    typer.echo("  History is not supported by this provider.")
                except Exception as exc:
                    typer.echo(f"  History error: {exc}", err=True)
                continue

            # Multiline prompt support via triple quotes
            content = line
            if stripped == '"""':
                ml_lines: list[str] = []
                while True:
                    try:
                        nxt = input("... ")
                    except EOFError:
                        break
                    if nxt.strip() == '"""':
                        break
                    ml_lines.append(nxt)
                content = "\n".join(ml_lines).strip()
                if not content:
                    continue

            adapter = adapters_map[ag.provider.value]
            receipt = asyncio.run(
                adapter.send(
                    SendRequest(
                        agent_id=ag.agent_id,
                        content=content,
                        conversation_id=conv_map.get(ag.agent_id),
                        wait=True,
                        timeout_s=timeout,
                    )
                )
            )
            if receipt.conversation_id:
                conv_map[ag.agent_id] = receipt.conversation_id

            if receipt.reply:
                typer.echo(f"\n[{label}] {receipt.reply}\n")
            elif receipt.status == OperationStatus.INDETERMINATE_DELIVERY.value:
                typer.echo(
                    f"  [indeterminate] {receipt.local_request_id}: delivery status uncertain (not automatically resent). "
                    f"Check with: stratosphere result {label} {receipt.local_request_id}"
                )
            elif not receipt.accepted:
                typer.echo(f"  [rejected: {receipt.error_code}] {receipt.error_message or receipt.status}")
            else:
                typer.echo(
                    f"  [{receipt.status}] {receipt.local_request_id} (no reply within {timeout}s). "
                    f"Check later: stratosphere wait {label} {receipt.local_request_id}"
                )
    finally:
        reg.close()


@app.command("unresolved")
def unresolved_ops(
    account: Optional[str] = typer.Option(None, "--account"),
    agent: Optional[str] = typer.Option(None, "--agent"),
    json_out: bool = typer.Option(False, "--json"),
):
    reg, _ = _get_store()
    try:
        ops = reg.list_unresolved_operations(account_id=account, agent_id=agent)
        if json_out:
            typer.echo(json.dumps(ops, indent=2, default=str))
        else:
            for op in ops:
                typer.echo(f"{op['local_request_id']}  {op['provider']}  agent={op['agent_id']}  status={op['status']}")
    finally:
        reg.close()


@app.command("abandon")
def abandon_op(
    local_request_id: str,
    reason: str = typer.Option("operator_abandoned_local_observation", "--reason"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Abandon local observation of an unresolved operation (does NOT cancel remote execution)."""
    reg, _ = _get_store()
    try:
        updated = reg.abandon_operation_local(local_request_id, reason=reason)
        if not updated:
            if json_out:
                typer.echo(json.dumps({"error_code": "not_found", "error": "unresolved operation not found"}, indent=2))
            else:
                typer.echo("unresolved operation not found", err=True)
            raise typer.Exit(1)
        payload = {"abandoned_local": True, "remote_cancelled": False, "operation": updated}
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            typer.echo(f"abandoned local observation of {local_request_id} (remote execution not cancelled)")
    finally:
        reg.close()


@app.command("doctor")
def doctor(
    fix: bool = typer.Option(False, "--fix", help="Perform safe local infrastructure repairs only (dirs, trusted_bridges.json, stopped systemd units)"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Inspect services, binaries, shared transports, ingress, bindings, unresolved ops, and exact next actions."""
    reg, creds_store = _get_store()
    try:
        root = state_root_dir()
        repairs: list[str] = []

        if fix:
            root.mkdir(parents=True, exist_ok=True, mode=0o700)
            os.chmod(root, 0o700)
            repairs.append("ensured_private_state_dir")
            if any((root / "dots-bridges" / i / "bridge.toml").is_file() for i in ALLOWED_DOTS_INSTANCES):
                sync_trusted_bridges_json(root)
                repairs.append("synced_trusted_bridges_json")
            stopped_svcs = [
                svc
                for svc in (
                    "stratosphere-dot-personal.service",
                    "stratosphere-dot-business-1.service",
                    "stratosphere-dot-business-2.service",
                    "stratosphere.service",
                    "stratosphere-ingress-proxy.service",
                )
                if systemd_service_state(svc) not in ("active", "unavailable")
            ]
            if stopped_svcs:
                reload_systemd_services(stopped_svcs)
                repairs.extend(f"restarted:{s}" for s in stopped_svcs)

        dots_bin = _dots_bridge_binary()
        muse_bin = _default_muse_binary()
        beeper_appimage = Path.home() / ".local" / "bin" / "beeper-desktop.AppImage"
        beeper_installed = beeper_appimage.is_file()
        beeper_reachable = is_beeper_api_reachable(timeout=0.5)

        def _provider_installed(provider_value: str) -> bool:
            if provider_value == Provider.OPENAI_DOTS.value:
                return bool(dots_bin)
            if provider_value == Provider.META_MUSE.value:
                return bool(muse_bin)
            if provider_value in (Provider.HARK.value, Provider.INSTINCT.value):
                return beeper_installed or beeper_reachable
            return True

        ad_map = _adapters(reg, creds_store)
        bindings = []
        for acc in reg.list_accounts():
            ags = reg.list_agents(acc.account_id)
            health_info = None
            if ags and acc.provider.value in ad_map:
                try:
                    h = asyncio.run(ad_map[acc.provider.value].health(ags[0].agent_id))
                    health_info = {"connected": h.connected, "status": h.status, "details": h.details}
                except Exception:
                    health_info = {"connected": False, "status": "probe_error"}
            installed_ok = _provider_installed(acc.provider.value)
            has_cred = bool(acc.credential_ref and creds_store.get(acc.credential_ref) is not None)
            configured_ok = bool(
                acc.binding_id
                and has_cred
                and acc.verification_status not in (VerificationState.DISABLED.value, VerificationState.REVOKED.value)
            )
            h_status = (health_info or {}).get("status")
            h_connected = bool((health_info or {}).get("connected"))
            reachable_ok = bool(
                configured_ok
                and (
                    h_connected
                    or h_status in (
                        VerificationState.BRIDGE_AUTHENTICATED.value,
                        VerificationState.SUBSCRIPTION_VERIFIED.value,
                        VerificationState.AGENT_RESPONSE_VERIFIED.value,
                        "connected",
                    )
                )
            )
            verified_ok = bool(
                configured_ok
                and h_connected
                and acc.verification_status in VERIFIED_DISPATCH_STATES
            )
            bindings.append(
                {
                    "account_id": acc.account_id,
                    "provider": acc.provider.value,
                    "alias": acc.alias,
                    "verification_status": acc.verification_status,
                    "binding_id": acc.binding_id,
                    "stages": {
                        "installed": installed_ok,
                        "configured": configured_ok,
                        "reachable": reachable_ok,
                        "verified": verified_ok,
                    },
                    "health": health_info,
                }
            )

        systemd_services = {
            svc: systemd_service_state(svc)
            for svc in (
                "stratosphere-dot-personal.service",
                "stratosphere-dot-business-1.service",
                "stratosphere-dot-business-2.service",
                "stratosphere.service",
                "stratosphere-ingress-proxy.service",
            )
        }
        env_cfg = read_service_env(root)
        ingress_hosts = {
            "callbacks": env_cfg.get("STRATOSPHERE_INGRESS_HOST", ""),
            "dot-personal": env_cfg.get("STRATOSPHERE_DOT_PERSONAL_HOST", ""),
            "dot-business-1": env_cfg.get("STRATOSPHERE_DOT_BUSINESS_1_HOST", ""),
            "dot-business-2": env_cfg.get("STRATOSPHERE_DOT_BUSINESS_2_HOST", ""),
        }
        ingress_configured = all(v and v not in ("127.0.0.1", "localhost") for v in ingress_hosts.values())
        unresolved = reg.list_unresolved_operations()
        connections = inspect_all_connections(reg, creds_store, state_root=root)

        next_actions: list[str] = []
        if any(st not in ("active", "unavailable") for st in systemd_services.values()):
            next_actions.append("Run 'stratosphere doctor --fix' to restart stopped local systemd user services.")
        if not ingress_configured:
            next_actions.append("Configure 4 distinct public HTTPS hostnames: stratosphere setup ingress")
        for c in connections:
            if c.key in QUALIFIABLE_KEYS and c.state != "Live qualified":
                next_actions.append(f"{c.key}: {c.next_action}")
        if unresolved:
            next_actions.append(f"{len(unresolved)} unresolved operation(s): inspect with 'stratosphere unresolved'")

        info = {
            "python": sys.version.split()[0],
            "db": str(reg.db_path),
            "accounts": len(bindings),
            "agents": len(reg.list_agents()),
            "dots_bridge_binary": dots_bin,
            "muse_cli_binary": muse_bin,
            "beeper_installed": beeper_installed,
            "beeper_api_reachable": beeper_reachable,
            "systemd_services": systemd_services,
            "ingress_configured": ingress_configured,
            "ingress_hosts": ingress_hosts,
            "unresolved_operations": len(unresolved),
            "repairs_applied": repairs,
            "bindings": bindings,
            "connections": [
                {"key": c.key, "state": c.state, "alias": c.alias, "next_action": c.next_action}
                for c in connections
            ],
            "next_actions": next_actions,
        }
        if json_out:
            typer.echo(json.dumps(info, indent=2, default=str))
        else:
            typer.echo(f"python: {info['python']}  db: {info['db']}")
            typer.echo(
                f"binaries: dots-bridge={'ok' if info['dots_bridge_binary'] else 'missing'}  "
                f"muse-cli={'ok' if info['muse_cli_binary'] else 'missing'}  "
                f"beeper={'installed' if info['beeper_installed'] else 'not installed'} (api={'up' if info['beeper_api_reachable'] else 'down'})"
            )
            typer.echo("services: " + "  ".join(f"{k.replace('.service', '')}={v}" for k, v in systemd_services.items()))
            typer.echo(f"public ingress: {'configured' if ingress_configured else 'not configured (run: stratosphere setup ingress)'}")
            typer.echo(f"accounts: {info['accounts']}  agents: {info['agents']}  unresolved_ops: {info['unresolved_operations']}")
            if repairs:
                typer.echo(f"repairs applied: {', '.join(repairs)}")
            for c in connections:
                typer.echo(f"  - {c.label:<26} ({c.key:<14}): {c.state}")
            if next_actions:
                typer.echo("\nRecommended next actions:")
                for act in next_actions[:6]:
                    typer.echo(f"  * {act}")
    finally:
        reg.close()


provision_app = typer.Typer(help="Secure local provisioning helpers for Spark OAuth approval codes, Poke callbacks, and Dots enrollment.")
app.add_typer(provision_app, name="provision")


@app.command("disable")
def disable_cmd(
    target: str = typer.Argument(..., help="Account alias or account_id to disable"),
    reason: str = typer.Option("operator_disabled", "--reason", help="Operator reason for disabling this binding"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Disable a single account binding without deleting history or affecting other bindings."""
    reg, _ = _get_store()
    try:
        try:
            acc = resolve_account_target(reg, target)
        except (TargetNotFoundError, AmbiguousTargetError) as exc:
            if json_out:
                typer.echo(json.dumps({"error_code": "invalid_target", "error": str(exc)}, indent=2))
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        updated = reg.disable_account(acc.account_id, reason=reason)
        payload = {"disabled": True, "account_id": acc.account_id, "verification_status": updated.verification_status if updated else "disabled"}
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            typer.echo(f"Disabled {acc.alias or acc.account_id} ({acc.account_id}); other bindings remain unaffected.")
    finally:
        reg.close()


tokens_app = typer.Typer(help="Manage narrowly scoped per-agent dispatch/result HTTP tokens (operator-only).")
app.add_typer(tokens_app, name="tokens")


@tokens_app.command("create")
def tokens_create(
    label: str = typer.Argument(..., help="Human-readable label for the token"),
    agent: list[str] = typer.Option(..., "--agent", help="Allowed agent_id (repeatable; no wildcards)"),
    scope: list[str] = typer.Option(["dispatch", "read_result", "read_health"], "--scope", help="Allowed scope (dispatch, read_result, read_health)"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Issue a narrowly scoped dispatch/result token (never grants enrollment or revocation)."""
    reg, _ = _get_store()
    try:
        resolved_agents = [_resolve_agent_or_exit(reg, a, json_out).agent_id for a in agent]
        try:
            meta, raw_token = reg.create_scoped_token(label, resolved_agents, scopes=scope)
        except ValueError as exc:
            if json_out:
                typer.echo(json.dumps({"error_code": "invalid_token_request", "error": str(exc)}, indent=2))
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        payload = {"token": raw_token, **meta}
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            typer.echo(f"Created token {meta['token_id']} ({label}) for agents={meta['allowed_agent_ids']} scopes={meta['scopes']}")
            typer.echo(f"Token (shown once): {raw_token}")
    finally:
        reg.close()


@tokens_app.command("list")
def tokens_list(json_out: bool = typer.Option(False, "--json")):
    """List scoped dispatch tokens (redacted)."""
    reg, _ = _get_store()
    try:
        toks = reg.list_scoped_tokens()
        if json_out:
            typer.echo(json.dumps(toks, indent=2, default=str))
        else:
            for t in toks:
                state = "revoked" if t["revoked_at"] else "active"
                typer.echo(f"{t['token_id']}  [{state}]  {t['label']}  agents={t['allowed_agent_ids']}  scopes={t['scopes']}")
    finally:
        reg.close()


@tokens_app.command("revoke")
def tokens_revoke(token_id: str, json_out: bool = typer.Option(False, "--json")):
    """Revoke a scoped dispatch token immediately."""
    reg, _ = _get_store()
    try:
        ok = reg.revoke_scoped_token(token_id)
        if not ok:
            if json_out:
                typer.echo(json.dumps({"error_code": "not_found", "error": "token not found or already revoked"}, indent=2))
            else:
                typer.echo("token not found or already revoked", err=True)
            raise typer.Exit(1)
        if json_out:
            typer.echo(json.dumps({"revoked": True, "token_id": token_id}, indent=2))
        else:
            typer.echo(f"Revoked token {token_id}")
    finally:
        reg.close()


@provision_app.command("spark-approval")
def provision_spark_approval(
    account_id: str,
    rotate: bool = typer.Option(False, "--rotate", help="Generate and persist a fresh single-use owner approval code"),
    public_base_url: Optional[str] = typer.Option(None, "--public-base-url", help="Canonical public HTTPS origin for Spark MCP URL"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Retrieve or rotate the local Gemini Spark OAuth 2.1 owner approval code (STS-R10-004)."""
    reg, creds_store = _get_store()
    try:
        acc = _resolve_account_or_exit(reg, account_id, json_out)
        try:
            payload = provision_spark_approval_code(reg, creds_store, acc.account_id, rotate=rotate, public_base_url=public_base_url)
        except ValueError as exc:
            if json_out:
                typer.echo(json.dumps({"error_code": "account_not_found", "error": str(exc)}, indent=2))
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        if json_out:
            typer.echo(json.dumps(payload, indent=2))
        else:
            typer.echo(f"Spark account:         {payload['account_id']} ({payload['alias']})")
            typer.echo(f"MCP Connected App URL: {payload['mcp_url']}")
            typer.echo(f"Owner Approval Code:   {payload['oauth_approval_code']}{'  (rotated)' if payload['rotated'] else ''}")
    finally:
        reg.close()


@provision_app.command("poke-callback")
def provision_poke_callback(
    account_id: str,
    rotate: bool = typer.Option(False, "--rotate", help="Rotate the account-scoped Poke MCP callback Bearer token"),
    public_base_url: Optional[str] = typer.Option(None, "--public-base-url", help="Canonical public HTTPS origin for Poke callback URL"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Retrieve or rotate the local Poke MCP callback Bearer token and URL (STS-R10-004)."""
    reg, creds_store = _get_store()
    try:
        acc = _resolve_account_or_exit(reg, account_id, json_out)
        try:
            payload = provision_poke_callback_info(reg, creds_store, acc.account_id, rotate=rotate, public_base_url=public_base_url)
        except ValueError as exc:
            if json_out:
                typer.echo(json.dumps({"error_code": "account_not_found", "error": str(exc)}, indent=2))
            else:
                typer.echo(str(exc), err=True)
            raise typer.Exit(1)
        if json_out:
            typer.echo(json.dumps(payload, indent=2))
        else:
            typer.echo(f"Poke account:          {payload['account_id']} ({payload['alias']})")
            typer.echo(f"Callback MCP URL:      {payload['callback_mcp_url']}")
            typer.echo(f"Callback Bearer Token: {payload['callback_token']}{'  (rotated)' if payload['rotated'] else ''}")
    finally:
        reg.close()


@provision_app.command("dots-enroll")
def provision_dots_enroll(
    instance: str = typer.Argument(..., help="Dots bridge instance name (dot-personal, dot-business-1, dot-business-2)"),
    alias: Optional[str] = typer.Option(None, "--alias", help="Stratosphere account alias (defaults to instance name)"),
    subscription_id: Optional[str] = typer.Option(None, "--subscription-id", help="Explicit subscription_id if bridge has multiple"),
    channel: Optional[str] = typer.Option(None, "--channel", help="Optional channel override (otherwise discovered from bridge)"),
    json_out: bool = typer.Option(False, "--json"),
):
    """Enroll a paired OpenAI Dot directly from its local bridge.toml and authenticated /api/subscriptions."""
    if instance not in ALLOWED_DOTS_INSTANCES:
        msg = f"Unsupported Dots bridge instance '{instance}'. Expected one of: {', '.join(ALLOWED_DOTS_INSTANCES)}"
        typer.echo(json.dumps({"error_code": "invalid_dots_instance", "error": msg}, indent=2) if json_out else msg, err=not json_out)
        raise typer.Exit(2)

    reg, creds_store = _get_store()
    try:
        outcome = asyncio.run(
            enroll_dot_from_bridge(
                reg,
                creds_store,
                instance,
                alias=alias,
                subscription_id=subscription_id,
                channel=channel,
            )
        )
        auth_res = outcome.get("auth_result")
        if auth_res is not None:
            payload = auth_res.model_dump()
            if payload.get("identity"):
                payload["identity"] = _redact_account_dict(payload["identity"])
        else:
            payload = {
                "success": bool(outcome.get("ok")),
                "account_id": outcome.get("account_id"),
                "provider": Provider.OPENAI_DOTS.value,
                "verified": bool(outcome.get("verified")),
                "reused": bool(outcome.get("reused")),
                "error_code": outcome.get("error_code"),
                "error": outcome.get("error"),
            }
        if json_out:
            typer.echo(json.dumps(payload, indent=2, default=str))
        else:
            if outcome.get("ok"):
                typer.echo(f"enrolled {outcome['account_id']} (openai-dots / {outcome['alias']}) verified={outcome['verified']}")
            else:
                typer.echo(f"failed: {outcome.get('error')}", err=True)
        if not outcome.get("ok"):
            raise typer.Exit(1)
    finally:
        reg.close()


if __name__ == "__main__":
    app()
