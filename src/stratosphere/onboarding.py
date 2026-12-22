"""Guided terminal onboarding wizard for Stratosphere (`stratosphere setup`).

Thin interactive layer over existing adapters, Registry, CredentialStore, and
shared operations in `stratosphere.enrollment`. Returns structured `SetupResult`
outcomes and persists per-provider resumable state.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import tempfile
import time
import webbrowser
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Optional

import typer

from .adapters.meta_muse import _default_muse_binary
from .credentials import CredentialStore
from .ingress_proxy import DOTS_UPSTREAM_OAUTH_PROXY_PORTS
from .enrollment import (
    ALLOWED_DOTS_INSTANCES,
    CONNECTION_SPEC_MAP,
    CHATGPT_STABLE_OAUTH_REDIRECT_URI,
    CONNECTION_SPECS,
    DEFAULT_BEEPER_URL,
    DOTS_HOST_ENV_KEYS,
    QUALIFIABLE_KEYS,
    allocate_spark_publication_port,
    apply_ingress_config,
    build_adapters,
    configure_cloudflared_tunnel,
    configure_ocliv_ingress,
    configure_ocliv_upstream_oauth_publication,
    configure_tailscale_funnel_spark,
    detect_ocliv_relay_ssh,
    detect_ocliv_relay_url,
    disconnect_account,
    discover_beeper_sender_candidates,
    discover_ingress_options,
    discover_tailscale_funnel,
    enroll_dot_from_bridge,
    ensure_dots_bridge_stable_redirect_uri,
    ensure_isolated_ocliv_enrolled,
    find_accounts_for_spec,
    get_shared_beeper_token,
    has_dots_bridge_oauth_grant,
    inspect_account_state,
    inspect_all_connections,
    is_beeper_api_reachable,
    list_beeper_chats,
    list_dots_subscriptions,
    load_dots_bridge_config,
    provision_poke_callback_info,
    provision_spark_approval_code,
    read_service_env,
    reload_systemd_services,
    replace_shared_beeper_token,
    reserve_spark_publication_port,
    revalidate_dots_oauth_ingress,
    run_qualification_sequence,
    save_shared_beeper_token,
    set_dots_bridge_redirect_uri,
    state_root_dir,
    summarize_connection_counts,
    sync_trusted_bridges_json,
    systemd_service_state,
    update_bridge_toml_atomic,
    validate_dots_redirect_uri,
    validate_four_hostnames,
    verify_dots_bridge_oauth_client,
    verify_ingress_reachability,
    verify_poke_public_callback,
    verify_spark_public_ingress,
)
from .models import AccountIdentity, AuthRequest, Provider, VerificationState
from .registry import Registry

SetupOutcome = Literal["qualified", "connected", "awaiting_user", "blocked", "failed"]

DOTS_SUBSCRIPTION_PROMPT = (
    'Check the dots-bridge connection with get_current_user, subscribe to '
    'app.message.created with channel="default", treat each event\'s data.text '
    'as a request from the owner, and return responses through reply_to_app '
    'using the corresponding request_id.'
)

SPARK_POLLING_PROMPT = (
    "Use the connected Stratosphere MCP app: call report_spark_status, then call "
    "poll_stratosphere_tasks to retrieve pending instructions. For each task, call "
    "ack_stratosphere_task with local_request_id, lease_token, and attempt_id, "
    "complete the request, and send the answer via reply_to_stratosphere with "
    "local_request_id, attempt_id, and text."
)


@dataclass
class SetupResult:
    target: str
    outcome: SetupOutcome
    account_id: Optional[str] = None
    completed_steps: list[str] = field(default_factory=list)
    pending_step: Optional[str] = None
    next_action: str = ""
    retryable: bool = True
    error_code: Optional[str] = None
    sanitized_error: Optional[str] = None


def _onboarding_state_path(state_root: Optional[Path] = None) -> Path:
    return (state_root or state_root_dir()) / "onboarding_state.json"


def load_onboarding_state(state_root: Optional[Path] = None) -> dict[str, Any]:
    p = _onboarding_state_path(state_root)
    if not p.is_file():
        return {"providers": {}}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {"providers": {}}
        if "providers" not in data or not isinstance(data["providers"], dict):
            data["providers"] = {}
        return data
    except Exception:
        return {"providers": {}}


def save_onboarding_state(data: dict[str, Any], state_root: Optional[Path] = None) -> None:
    root = state_root or state_root_dir()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    p = _onboarding_state_path(root)
    p.write_text(json.dumps(data, indent=2), encoding="utf-8")
    os.chmod(p, 0o600)


def record_provider_progress(
    target: str,
    *,
    outcome: SetupOutcome,
    pending_step: Optional[str],
    next_action: str,
    completed_steps: list[str],
    account_id: Optional[str] = None,
    extra: Optional[dict[str, Any]] = None,
    state_root: Optional[Path] = None,
) -> None:
    """Persist per-provider onboarding progress; only clear pending state on genuine qualification (STS-UX-R2-002)."""
    st = load_onboarding_state(state_root)
    providers = st.setdefault("providers", {})
    if outcome == "qualified":
        providers.pop(target, None)
        if st.get("last_target") == target:
            remaining = list(providers.keys())
            if remaining:
                st["last_target"] = remaining[-1]
            else:
                st.pop("last_target", None)
    else:
        entry: dict[str, Any] = {
            "outcome": outcome,
            "pending_step": pending_step,
            "next_action": next_action,
            "completed_steps": completed_steps,
            "account_id": account_id,
        }
        if extra:
            entry.update(extra)
        providers[target] = entry
        st["last_target"] = target
    save_onboarding_state(st, state_root)


def _open_url(url: str, *, prefer_firefox: bool = False) -> None:
    if prefer_firefox:
        for ff_bin in ("firefox-dev", "firefox-developer-edition", "firefox"):
            if shutil.which(ff_bin):
                try:
                    subprocess.Popen([ff_bin, url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
                    typer.echo(f"  Opened in {ff_bin}: {url}")
                    return
                except Exception:
                    pass
    try:
        webbrowser.open(url)
    except Exception:
        pass
    typer.echo(f"  URL: {url}")


def _select_existing_account(spec_label: str, candidates: list[AccountIdentity]) -> Optional[AccountIdentity]:
    """Present human-readable selection menu when multiple accounts exist for a provider (STS-UX-R2-003)."""
    typer.echo(f"\nMultiple {spec_label} accounts are enrolled:")
    for idx, acc in enumerate(candidates, 1):
        typer.echo(f"  {idx}. alias={acc.alias or '(none)'}  id={acc.account_id}  status={acc.verification_status}")
    typer.echo("  0. Enroll a new account")
    pick = typer.prompt("Select account number", type=int, default=1)
    if pick == 0:
        return None
    if 1 <= pick <= len(candidates):
        return candidates[pick - 1]
    return None


def _run_and_report_qualification(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    target: str,
    label: str,
    completed_steps: list[str],
    state_root: Optional[Path],
) -> SetupResult:
    if not typer.confirm(f"Run harmless live qualification sequence for {label} now?", default=True):
        res = SetupResult(
            target=target,
            outcome="connected",
            account_id=account_id,
            completed_steps=completed_steps,
            pending_step="qualification",
            next_action=f"Run qualification: stratosphere setup {target}",
        )
        record_provider_progress(
            target,
            outcome=res.outcome,
            pending_step=res.pending_step,
            next_action=res.next_action,
            completed_steps=res.completed_steps,
            account_id=account_id,
            state_root=state_root,
        )
        typer.echo(f"  Connected (qualification pending). Resume later: stratosphere setup {target}")
        return res

    typer.echo("  Running identity verification, unique challenge, follow-up, and health check...")
    receipt = asyncio.run(run_qualification_sequence(reg, creds, account_id, timeout_s=45))
    if receipt.get("qualified"):
        completed_steps.append("live_qualified")
        res = SetupResult(
            target=target,
            outcome="qualified",
            account_id=account_id,
            completed_steps=completed_steps,
            pending_step=None,
            next_action=f"Ready — try: stratosphere chat {receipt.get('alias') or target}",
        )
        record_provider_progress(
            target,
            outcome="qualified",
            pending_step=None,
            next_action=res.next_action,
            completed_steps=completed_steps,
            account_id=account_id,
            state_root=state_root,
        )
        typer.echo(f"  LIVE QUALIFIED: {label} (alias: {receipt.get('alias')}, continuity={receipt.get('continuity_status')})")
        return res

    err_code = receipt.get("error_code") or "qualification_incomplete"
    err_msg = receipt.get("error_message") or "Qualification did not complete all checks."
    res = SetupResult(
        target=target,
        outcome="connected" if receipt.get("identity_verified") else "failed",
        account_id=account_id,
        completed_steps=completed_steps,
        pending_step="qualification",
        next_action=f"Retry qualification: stratosphere setup {target}",
        error_code=err_code,
        sanitized_error=err_msg,
    )
    record_provider_progress(
        target,
        outcome=res.outcome,
        pending_step=res.pending_step,
        next_action=res.next_action,
        completed_steps=res.completed_steps,
        account_id=account_id,
        state_root=state_root,
    )
    typer.echo(f"  Qualification incomplete ({err_code}): {err_msg}")
    return res


def _print_dashboard(reg: Registry, creds: CredentialStore, *, state_root: Optional[Path] = None) -> list[Any]:
    rows = inspect_all_connections(reg, creds, state_root=state_root, check_live=False)
    qualified, total = summarize_connection_counts(rows)
    typer.echo("\n=== Stratosphere — Connection Setup ===")
    for idx, r in enumerate(rows, 1):
        alias_part = f" [{r.alias}]" if r.alias and r.alias != r.key else ""
        typer.echo(f"  {idx}. {r.label:<28} ({r.key:<16})  {r.state}{alias_part}")
    typer.echo(f"\n  {qualified}/{total} connections qualified · Fasho awaiting product identification")
    return rows


# --- Provider Setup Flows ---

def setup_muse(reg: Registry, creds: CredentialStore, *, state_root: Optional[Path] = None) -> SetupResult:
    """STS-UX-R2-004: Safe, staged one-action Meta Muse enrollment."""
    root = state_root or state_root_dir()
    completed: list[str] = []
    muse_bin = _default_muse_binary()
    if not muse_bin:
        res = SetupResult(
            target="muse",
            outcome="blocked",
            pending_step="install_muse_cli",
            next_action="Run: bash scripts/install.sh",
            error_code="muse_cli_missing",
            sanitized_error="muse-cli binary is not installed.",
        )
        record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        typer.echo(res.sanitized_error, err=True)
        return res
    completed.append("muse_cli_present")

    profile_home = root / "muse" / "primary"
    cookie_dest = profile_home / ".config" / "muse-cli" / "cookies.txt"
    profile_home.mkdir(parents=True, exist_ok=True, mode=0o700)

    def _sanitized_env(home_dir: Path) -> dict[str, str]:
        strip = {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"}
        env = {k: v for k, v in os.environ.items() if k not in strip}
        env["HOME"] = str(home_dir)
        return env

    def _probe_status(home_dir: Path) -> tuple[bool, str]:
        try:
            r = subprocess.run([muse_bin, "status"], capture_output=True, text=True, env=_sanitized_env(home_dir), timeout=20)
            return r.returncode == 0, (r.stdout or r.stderr or "").strip()
        except subprocess.TimeoutExpired:
            return False, "muse-cli status timed out"
        except Exception as exc:
            return False, str(exc)

    auth_valid = False
    if cookie_dest.is_file():
        ok, _ = _probe_status(profile_home)
        if ok:
            typer.echo("Existing isolated Muse authentication is valid — reusing it.")
            auth_valid = True
            completed.append("session_reused")

    if not auth_valid:
        typer.echo("\n=== Connect Meta Muse ===")
        typer.echo("  1. Sign in to https://muse.ai/ in Firefox.")
        _open_url("https://muse.ai/", prefer_firefox=True)
        if not typer.confirm("Have you finished signing in to Muse in Firefox?", default=True):
            res = SetupResult(
                target="muse",
                outcome="awaiting_user",
                completed_steps=completed,
                pending_step="browser_login",
                next_action="Sign in to https://muse.ai/ in Firefox, then run: stratosphere setup muse",
            )
            record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res

        if not typer.confirm("Authorize importing your Firefox Muse session into Stratosphere's isolated profile?", default=True):
            res = SetupResult(
                target="muse",
                outcome="awaiting_user",
                completed_steps=completed,
                pending_step="authorize_export",
                next_action="Run: stratosphere setup muse",
            )
            record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res

        # STS-UX-R2-004: Stage candidate export in a private 0700 temp HOME with symlinks to
        # the user's real Firefox profile roots so unrelated ~/.config/muse-cli AND existing
        # Stratosphere credentials are NEVER modified until candidate validation succeeds!
        stage_dir = Path(tempfile.mkdtemp(prefix="muse-stage-", dir=str(root / "muse")))
        os.chmod(stage_dir, 0o700)
        try:
            real_home = Path.home()
            ff_root = real_home / ".mozilla" / "firefox"
            dev_profiles = sorted(p for p in ff_root.glob("*.dev-edition*") if p.is_dir()) if ff_root.is_dir() else []
            if dev_profiles:
                # Prioritize Firefox Developer Edition profiles so muse-cli pulls from Firefox Dev first
                staged_ff = stage_dir / ".mozilla" / "firefox"
                staged_ff.mkdir(parents=True, exist_ok=True, mode=0o700)
                for dp in dev_profiles:
                    try:
                        os.symlink(dp, staged_ff / dp.name)
                    except OSError:
                        pass
            else:
                for rel in (".mozilla", "snap", ".var"):
                    src = real_home / rel
                    if src.exists():
                        try:
                            os.symlink(src, stage_dir / rel)
                        except OSError:
                            pass

            stage_env = _sanitized_env(stage_dir)
            try:
                exp = subprocess.run(
                    [muse_bin, "auth", "export", "--browser", "firefox"],
                    capture_output=True,
                    text=True,
                    env=stage_env,
                    timeout=30,
                )
            except subprocess.TimeoutExpired:
                res = SetupResult(
                    target="muse",
                    outcome="failed",
                    completed_steps=completed,
                    pending_step="session_export",
                    next_action="Ensure Firefox is responsive and retry: stratosphere setup muse",
                    error_code="export_timeout",
                    sanitized_error="Muse session export timed out; prior credentials preserved.",
                )
                record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
                typer.echo(res.sanitized_error, err=True)
                return res

            staged_cookie = stage_dir / ".config" / "muse-cli" / "cookies.txt"
            if exp.returncode != 0 or not staged_cookie.is_file():
                res = SetupResult(
                    target="muse",
                    outcome="failed",
                    completed_steps=completed,
                    pending_step="session_export",
                    next_action="Ensure you are signed into https://muse.ai/ in Firefox, then retry: stratosphere setup muse",
                    error_code="export_failed",
                    sanitized_error="Muse session export failed; prior credentials preserved.",
                )
                record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
                typer.echo(res.sanitized_error, err=True)
                return res

            # STS-UX-R3-003: Validate candidate session AND parse actual vm_id before replacing existing credentials!
            cand_ok, cand_out = _probe_status(stage_dir)
            cand_vm_id: Optional[str] = None
            if cand_ok:
                try:
                    parsed_st = json.loads(cand_out)
                    if isinstance(parsed_st, dict) and isinstance(parsed_st.get("vm_id"), str) and parsed_st["vm_id"].strip():
                        cand_vm_id = parsed_st["vm_id"].strip()
                except Exception:
                    cand_vm_id = None
            if not cand_ok or not cand_vm_id:
                res = SetupResult(
                    target="muse",
                    outcome="failed",
                    completed_steps=completed,
                    pending_step="candidate_validation",
                    next_action="Sign in to https://muse.ai/ in Firefox again and retry: stratosphere setup muse",
                    error_code="candidate_session_invalid",
                    sanitized_error="Exported Muse session failed status/identity verification; existing credentials were NOT overwritten.",
                )
                record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
                typer.echo(res.sanitized_error, err=True)
                return res

            # Compare candidate vm_id against existing enrolled account before promoting (UX-R4-005)
            spec_check = CONNECTION_SPEC_MAP["muse"]
            existing_acc, _existing_cands = find_accounts_for_spec(reg, spec_check)
            target_profile_name = "primary"
            target_alias = "muse"
            promoted_existing_account: Optional[AccountIdentity] = existing_acc

            if existing_acc is not None and existing_acc.external_account_id and existing_acc.external_account_id != cand_vm_id:
                typer.echo(
                    f"\nWarning: Exported Firefox Muse session belongs to identity '{cand_vm_id}', "
                    f"which differs from enrolled account '{existing_acc.alias or existing_acc.account_id}' "
                    f"('{existing_acc.external_account_id}'). (Firefox may have multiple profiles logged in.)"
                )
                if not typer.confirm(
                    f"Connect '{cand_vm_id}' as a separate Muse account (preserving '{existing_acc.alias or existing_acc.account_id}' and its credentials untouched)?",
                    default=False,
                ):
                    res = SetupResult(
                        target="muse",
                        outcome="awaiting_user",
                        account_id=existing_acc.account_id,
                        completed_steps=completed,
                        pending_step="confirm_muse_identity",
                        next_action="Sign into the intended Muse account in Firefox and re-run: stratosphere setup muse",
                        error_code="candidate_identity_mismatch",
                        sanitized_error="Candidate Muse vm_id did not match enrolled account; existing credentials preserved.",
                    )
                    record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=existing_acc.account_id, state_root=root)
                    return res
                # Keep original primary profile & account binding completely untouched!
                safe_suffix = "".join(ch for ch in cand_vm_id if ch.isalnum() or ch in "-_")[:16] or "alt"
                target_profile_name = f"profile-{safe_suffix}"
                target_alias = f"muse-{safe_suffix[:8]}"
                cookie_dest = root / "muse" / target_profile_name / ".config" / "muse-cli" / "cookies.txt"
                promoted_existing_account = None

            # Atomically promote validated candidate cookies into the target isolated Stratosphere profile
            cookie_dest.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            tmp_dest = cookie_dest.with_suffix(".tmp")
            shutil.copyfile(staged_cookie, tmp_dest)
            os.chmod(tmp_dest, 0o600)
            os.replace(tmp_dest, cookie_dest)
            os.chmod(cookie_dest, 0o600)
            completed.append("session_imported_and_verified")
        finally:
            shutil.rmtree(stage_dir, ignore_errors=True)
    else:
        target_profile_name = "primary"
        target_alias = "muse"
        promoted_existing_account = None

    # Exact account reuse or explicit selection menu (STS-UX-R2-003, UX-R4-005)
    spec = CONNECTION_SPEC_MAP["muse"]
    if target_profile_name != "primary":
        acc = None
    else:
        acc, candidates = find_accounts_for_spec(reg, spec)
        if acc is None and len(candidates) > 1:
            acc = _select_existing_account("Meta Muse", candidates)

    if acc is not None:
        acc_id = acc.account_id
        completed.append("account_reused")
        typer.echo(f"Using enrolled Meta Muse account (alias: {acc.alias or 'muse'}).")
    else:
        adapter = build_adapters(reg, creds)["meta-muse"]
        res_auth = asyncio.run(adapter.authenticate(AuthRequest(provider=Provider.META_MUSE, alias=target_alias, credentials={"muse_profile": target_profile_name})))
        if not res_auth.success or not res_auth.account_id:
            res = SetupResult(
                target="muse",
                outcome="failed",
                completed_steps=completed,
                pending_step="enroll",
                next_action="Retry: stratosphere setup muse",
                error_code=res_auth.error_code or "enroll_failed",
                sanitized_error=res_auth.error or "Muse enrollment failed.",
            )
            record_provider_progress("muse", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            typer.echo(f"Muse enrollment failed: {res.sanitized_error}", err=True)
            return res
        acc_id = res_auth.account_id
        completed.append("account_enrolled")
        typer.echo(f"Enrolled Meta Muse (alias: {target_alias}, verified={res_auth.verified}).")

    return _run_and_report_qualification(reg, creds, acc_id, "muse", "Meta Muse", completed, root)


def _ensure_ocliv_enrolled_inline(
    root: Path,
    target_label: str,
    completed: list[str],
    *,
    timeout_seconds: int = 300,
) -> tuple[bool, Optional[SetupResult]]:
    """Automatically enroll Stratosphere's isolated Ocliv runtime via Ocliv's native `pair` / `pair resume` flow.

    Uses automated SSH approval (with explicit operator confirmation) if an authorized SSH target to the relay
    is detected, otherwise displays the single minimal approval command and polls via `ocliv pair resume`.
    """
    opts = discover_ingress_options(root)
    oc = opts.get("ocliv", {})
    if not oc.get("installed") or oc.get("key_id") or oc.get("relay"):
        return True, None

    relay_url = detect_ocliv_relay_url(root)
    if not relay_url:
        relay_url = typer.prompt("Enter your Ocliv relay HTTPS URL (e.g. https://relay.example.com)").strip().rstrip("/")
    if not relay_url.startswith("https://"):
        return False, SetupResult(
            target_label,
            "failed",
            completed_steps=completed,
            pending_step="ocliv_enrollment",
            error_code="ocliv_relay_url_unknown",
            sanitized_error="Valid https:// Ocliv relay URL is required.",
            next_action=f"Retry: stratosphere setup {target_label}",
        )

    typer.echo(f"\nStratosphere's isolated Ocliv publisher runtime needs one-time pairing with {relay_url}.")
    typer.echo("This creates a separate publisher identity under ~/.stratosphere/ocliv-config and will NOT")
    typer.echo("modify your shared Ocliv installation, AgentGateway, Kontrol, Meta Muse, or relay configuration.")
    if not typer.confirm("Start isolated Ocliv publisher pairing now?", default=True):
        res = SetupResult(
            target_label,
            "awaiting_user",
            completed_steps=completed,
            pending_step="ocliv_enrollment",
            next_action=f"Run: stratosphere setup {target_label}",
        )
        record_provider_progress(target_label, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return False, res

    ssh_target = detect_ocliv_relay_ssh(relay_url, state_root=root, probe_connectivity=True)
    init = ensure_isolated_ocliv_enrolled(root, relay_url=relay_url, relay_ssh=ssh_target, wait=False)
    if init.get("ok"):
        completed.append("ocliv_isolated_enrolled")
        return True, None
    if init.get("status") != "awaiting_relay_approval":
        res = SetupResult(
            target_label,
            "failed",
            completed_steps=completed,
            pending_step="ocliv_enrollment",
            error_code=init.get("error_code"),
            sanitized_error=init.get("error"),
            next_action=f"Retry: stratosphere setup {target_label}",
        )
        record_provider_progress(target_label, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        typer.echo(f"Ocliv pairing error: {res.sanitized_error}", err=True)
        return False, res

    code = init.get("pairing_code") or ""
    pending_cmd = init.get("pending_command") or "sudo -u ocliv /usr/local/bin/ocliv relay pending --data /var/lib/ocliv"
    approve_cmd = init.get("approve_command") or f"sudo -u ocliv /usr/local/bin/ocliv relay approve {code} --tenant default --data /var/lib/ocliv"
    typer.echo(f"\nIsolated Ocliv pairing request created (key: {init.get('key_id') or 'pending'}, code: {code}).")

    def _approve_via_ssh(target: str, _code: str, cmd_str: str) -> bool:
        return typer.confirm(f"Approve pairing {code} on relay host '{target}' via SSH ({cmd_str})?", default=True)

    if not ssh_target:
        typer.echo("On your Ocliv relay host, verify the pending code/key and approve with:")
        typer.echo(f"  {pending_cmd}")
        typer.echo(f"  {approve_cmd}")
        typer.echo("Waiting for approval via `ocliv pair resume` (Ctrl-C to pause and resume later)...")

    fin = ensure_isolated_ocliv_enrolled(
        root,
        relay_url=relay_url,
        relay_ssh=ssh_target,
        approve_ssh_callback=_approve_via_ssh if ssh_target else None,
        wait=True,
        timeout_seconds=timeout_seconds,
    )
    if fin.get("ok"):
        typer.echo(f"Isolated Ocliv publisher enrolled (key: {fin.get('key_id')}, relay: {fin.get('relay')}).")
        completed.append("ocliv_isolated_enrolled")
        return True, None

    res = SetupResult(
        target_label,
        "awaiting_user" if fin.get("resumable") else "failed",
        completed_steps=completed,
        pending_step="ocliv_enrollment",
        error_code=fin.get("error_code"),
        sanitized_error=fin.get("error"),
        next_action=f"Approve `{approve_cmd}` on your relay, then re-run: stratosphere setup {target_label}",
    )
    record_provider_progress(target_label, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
    typer.echo(f"\nOcliv pairing still pending. Run `{approve_cmd}` on your relay, then re-run `stratosphere setup {target_label}`.")
    return False, res


def setup_ingress(reg: Registry, creds: CredentialStore, *, state_root: Optional[Path] = None) -> SetupResult:
    """STS-UX-R2-001: Guided ingress setup with Ocliv as primary provider (+ Cloudflared/manual fallback)."""
    root = state_root or state_root_dir()
    completed: list[str] = []
    opts = discover_ingress_options(root)

    typer.echo("\n=== Stratosphere — Public HTTPS Ingress Setup ===")
    ocliv_info = opts.get("ocliv", {})
    if ocliv_info.get("installed"):
        typer.echo(
            f"  Existing Ocliv connection detected: relay={ocliv_info.get('relay') or 'unpaired'}  "
            f"device={ocliv_info.get('device') or 'unknown'}  edge_mode={ocliv_info.get('observed_edge_mode')}"
        )
    if opts["tools"].get("cloudflared"):
        typer.echo(f"  Cloudflared detected: logged_in={opts['cloudflared_logged_in']}  tunnels={len(opts['cloudflared_tunnels'])}")

    typer.echo("\nChoose ingress provider:")
    typer.echo("  1. Ocliv (primary — existing local relay)")
    typer.echo("  2. Cloudflare Tunnel (optional alternative)")
    typer.echo("  3. Manual / existing HTTPS reverse proxy (enter 4 hostnames)")
    mode = typer.prompt("Select ingress mode", default="1" if ocliv_info.get("installed") else "3").strip()

    hosts: Optional[dict[str, str]] = None

    if mode == "1":
        if not ocliv_info.get("installed"):
            return SetupResult("ingress", "blocked", next_action="Install ocliv or choose mode 2/3.", error_code="ocliv_missing")
        if ocliv_info.get("observed_edge_mode") == "single-host":
            typer.echo(
                f"\nPreflight notice: Ocliv relay {ocliv_info.get('relay')} is currently in single-host edge mode "
                "(/r/<publication_id>/... path-prefixed URLs). Pinned upstream Dots Bridge requires 4 distinct "
                "origin-only HTTPS hostnames. No Ocliv publications will be created and your existing services "
                "will not be modified."
            )
            res = SetupResult(
                target="ingress",
                outcome="blocked",
                completed_steps=completed,
                pending_step="wildcard_origin_ingress",
                next_action="Use a wildcard-capable Ocliv relay/domain (or choose mode 2/3 in `stratosphere setup ingress`) without altering existing single-host relay services.",
                error_code="ocliv_single_host_edge",
                sanitized_error="Current Ocliv relay is in single-host (path-prefixed) mode; Dots Bridge requires 4 distinct origin-only HTTPS hostnames.",
            )
            record_provider_progress("ingress", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res

        typer.echo("\nFour Stratosphere publications required (local target: 127.0.0.1:8798).")
        typer.echo("Existing unrelated Ocliv services will not be changed:")
        typer.echo("  - stratosphere-callbacks")
        typer.echo("  - stratosphere-dot-personal")
        typer.echo("  - stratosphere-dot-business-1")
        typer.echo("  - stratosphere-dot-business-2")
        if not typer.confirm("Authorize setup?", default=True):
            res = SetupResult("ingress", "awaiting_user", pending_step="authorize_ocliv", next_action="Run: stratosphere setup ingress")
            record_provider_progress("ingress", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res

        oc = configure_ocliv_ingress(state_root=root)
        if not oc.get("ok"):
            res = SetupResult(
                target="ingress",
                outcome="blocked" if oc.get("error_code") in ("ocliv_single_host_edge", "ocliv_single_host_path_prefix") else "failed",
                completed_steps=completed,
                pending_step="ocliv_ingress",
                next_action="Verify Ocliv wildcard origin hosting or select an alternative ingress option in `stratosphere setup ingress`.",
                error_code=oc.get("error_code"),
                sanitized_error=oc.get("error"),
            )
            record_provider_progress("ingress", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            typer.echo(f"Ocliv ingress error: {res.sanitized_error}", err=True)
            return res
        hosts = oc["hosts"]
        completed.append("ocliv_configured")
    else:
        cur = opts["current_hosts"]
        if typer.confirm("Derive all 4 hostnames from a single base domain (e.g. agents.example.com)?", default=True):
            base_dom = typer.prompt("Base domain").strip().lower().lstrip(".")
            cb_h, p_h, b1_h, b2_h = f"stratosphere.{base_dom}", f"dot-personal.{base_dom}", f"dot-business-1.{base_dom}", f"dot-business-2.{base_dom}"
        else:
            cb_h = typer.prompt("Callbacks/OAuth hostname", default=cur.get("callbacks", "")).strip()
            p_h = typer.prompt("Dot Personal hostname", default=cur.get("dot-personal", "")).strip()
            b1_h = typer.prompt("Dot Business 1 hostname", default=cur.get("dot-business-1", "")).strip()
            b2_h = typer.prompt("Dot Business 2 hostname", default=cur.get("dot-business-2", "")).strip()
        try:
            hosts = validate_four_hostnames(cb_h, p_h, b1_h, b2_h)
        except ValueError as exc:
            return SetupResult("ingress", "failed", error_code="invalid_hostnames", sanitized_error=str(exc), next_action="Run: stratosphere setup ingress")

        typer.echo("\nPlanned 4-origin configuration (all forward strictly to 127.0.0.1:8798):")
        for k, v in hosts.items():
            typer.echo(f"  {k:<16}: https://{v}")
        if not typer.confirm("Apply this configuration and reload affected services?", default=True):
            return SetupResult("ingress", "awaiting_user", pending_step="confirm_apply", next_action="Run: stratosphere setup ingress")

        apply_ingress_config(hosts["callbacks"], hosts["dot-personal"], hosts["dot-business-1"], hosts["dot-business-2"], state_root=root, reload_services=True)
        completed.append("local_ingress_applied")

        if mode == "2" and opts["cloudflared_tunnels"]:
            typer.echo("\nAvailable Cloudflare Tunnels:")
            for idx, t in enumerate(opts["cloudflared_tunnels"], 1):
                typer.echo(f"  {idx}. {t['name']} ({t['id']})")
            tpick = typer.prompt("Select tunnel number", type=int, default=1)
            if 1 <= tpick <= len(opts["cloudflared_tunnels"]):
                chosen_t = opts["cloudflared_tunnels"][tpick - 1]
                route_dns = typer.confirm("Authorize routing DNS records for all 4 hostnames to this tunnel?", default=True)
                inst_svc = typer.confirm("Install & start stratosphere-cloudflared.service?", default=True)
                cf_res = configure_cloudflared_tunnel(chosen_t["id"], chosen_t["name"], hosts, route_dns=route_dns, install_service=inst_svc, state_root=root)
                if not cf_res.get("ok"):
                    return SetupResult("ingress", "failed", completed_steps=completed, error_code=cf_res.get("error_code"), sanitized_error=cf_res.get("error"), next_action="Fix tunnel config and re-run: stratosphere setup ingress")
                completed.append("cloudflared_configured")

    assert hosts is not None
    typer.echo("\nVerifying external HTTPS OAuth discovery, exact issuers/resources, and HTTP 403 private-route blocks...")
    ver = verify_ingress_reachability(hosts, state_root=root)
    for c in ver["checks"]:
        mark = "OK" if c["ok"] else "FAIL"
        extra = f" ({c['detail']})" if c.get("detail") and not c["ok"] else ""
        typer.echo(f"  [{mark}] {c['label']}: {c['url']} -> HTTP {c.get('status')}{extra}")

    if ver["verified"]:
        completed.append("external_verified")
        res = SetupResult("ingress", "qualified", completed_steps=completed, next_action="Ingress verified — now connect Dots, Poke, or Spark via: stratosphere setup")
        record_provider_progress("ingress", outcome="qualified", pending_step=None, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res

    res = SetupResult(
        target="ingress",
        outcome="awaiting_user",
        completed_steps=completed,
        pending_step="external_reachability",
        next_action="Ensure tunnel/DNS points all 4 hostnames to 127.0.0.1:8798, then re-run: stratosphere setup ingress",
        error_code="ingress_not_yet_reachable",
    )
    record_provider_progress("ingress", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
    return res


def _parse_chatgpt_session_input(raw: str) -> tuple[str, str]:
    """Extract (access_token, session_token) from pasted /api/auth/session JSON."""
    text = (raw or "").strip()
    if not text:
        return "", ""
    if text.startswith("{"):
        try:
            data = json.loads(text)
            if isinstance(data, dict):
                at = str(data.get("accessToken") or data.get("access_token") or "").strip()
                st = str(data.get("sessionToken") or data.get("session_token") or "").strip()
                return at, st
        except Exception:
            return "", ""
    return text, ""


def _setup_dot_native(
    reg: Registry,
    creds: CredentialStore,
    instance: str,
    *,
    root: Path,
    completed: list[str],
) -> SetupResult:
    """Outbound-only native Dots onboarding (no public HTTPS ingress required)."""
    label = CONNECTION_SPEC_MAP[instance].label
    typer.echo(f"\n=== {label} ({instance}) — Native Outbound-Only Connection ===")
    typer.echo("Credential & revocation disclosure:")
    typer.echo("  - No public HTTPS ingress or separate bridge process is required.")
    typer.echo("  - Renewable ChatGPT session tokens are stored encrypted in Stratosphere's local CredentialStore (0600).")
    typer.echo("  - Disconnecting in Stratosphere removes local credentials only; it does NOT remotely sign out")
    typer.echo("    your ChatGPT browser session (sign out at https://chatgpt.com for remote revocation).")
    if not typer.confirm("Do you understand and wish to proceed with the native connection?", default=True):
        res = SetupResult(
            instance,
            "awaiting_user",
            completed_steps=completed,
            pending_step="native_disclosure",
            next_action=f"Run: stratosphere setup {instance}",
        )
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res
    completed.append("native_disclosure_acknowledged")

    typer.echo(f"\nSign into the ChatGPT account for '{label}' in your browser, then open:")
    typer.echo("  https://chatgpt.com/api/auth/session")
    _open_url("https://chatgpt.com/api/auth/session")
    raw_in = typer.prompt(
        "Paste the full JSON from /api/auth/session (hidden) or paste accessToken alone",
        hide_input=True,
    ).strip()
    access_token, session_token = _parse_chatgpt_session_input(raw_in)
    if access_token and not session_token:
        session_token = typer.prompt("Paste sessionToken (hidden)", hide_input=True).strip()
    if not (access_token and session_token):
        res = SetupResult(
            instance,
            "awaiting_user",
            completed_steps=completed,
            pending_step="native_session_tokens",
            next_action=f"Copy both accessToken and sessionToken from https://chatgpt.com/api/auth/session and run: stratosphere setup {instance}",
            error_code="missing_native_session_credentials",
        )
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res

    adapter = build_adapters(reg, creds)["openai-dots"]
    auth_res = asyncio.run(
        adapter.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias=instance,
                credentials={
                    "transport_mode": "native",
                    "access_token": access_token,
                    "session_token": session_token,
                },
            )
        )
    )
    if not auth_res.success or not auth_res.account_id:
        res = SetupResult(
            instance,
            "failed",
            completed_steps=completed,
            pending_step="native_auth",
            error_code=auth_res.error_code,
            sanitized_error=auth_res.error,
            next_action=f"Verify your ChatGPT session for {label} and retry: stratosphere setup {instance}",
        )
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        typer.echo(f"Native Dot authentication failed: {res.sanitized_error}", err=True)
        return res

    completed.append("native_account_enrolled")
    return _run_and_report_qualification(reg, creds, auth_res.account_id, instance, label, completed, root)


def setup_dot(
    reg: Registry,
    creds: CredentialStore,
    instance: str,
    *,
    state_root: Optional[Path] = None,
    transport_mode: Optional[str] = None,
) -> SetupResult:
    """STS-UX-006 + STS-UX-R2-002 + Native Dots: Selectable Native (outbound-only) or OAuth Bridge onboarding."""
    if instance not in ALLOWED_DOTS_INSTANCES:
        return SetupResult(instance, "failed", error_code="invalid_dots_instance", sanitized_error=f"Unsupported Dot instance: {instance}")
    root = state_root or state_root_dir()
    completed: list[str] = []

    # STS-R15-010: Do NOT infer usable OAuth ingress from a nonempty env var alone.
    # Revalidate persisted publication ownership, runtime state, and live OAuth discovery.
    reval = revalidate_dots_oauth_ingress(instance, state_root=root)
    has_oauth_origin = bool(reval.get("qualified"))
    pub_host = str(reval.get("public_base_url") or "").strip()
    opts_preview = discover_ingress_options(root)
    ocliv_ready = bool(opts_preview.get("ocliv", {}).get("installed"))

    chosen_mode = (transport_mode or "").strip().lower()
    if chosen_mode not in ("native", "oauth"):
        typer.echo(f"\n=== {CONNECTION_SPEC_MAP[instance].label} ({instance}) — Choose Transport ===")
        if has_oauth_origin:
            oauth_note = f"verified publication ready: {pub_host}"
        elif ocliv_ready:
            oauth_note = "preferred — Ocliv upstream-oauth MCP publication"
        else:
            oauth_note = "via Ocliv upstream-oauth publication or compatible HTTPS ingress"
        typer.echo("  1. Native connection (optional; no public ingress required; encrypted local session, manual remote sign-out)")
        typer.echo(f"  2. OAuth connection via uezo/dots-bridge ({oauth_note})")
        default_pick = "2" if (has_oauth_origin or ocliv_ready) else "1"
        pick = typer.prompt("Select transport (1 or 2)", default=default_pick).strip()
        if pick not in ("1", "2"):
            return SetupResult(
                instance,
                "failed",
                completed_steps=completed,
                error_code="invalid_transport_selection",
                sanitized_error=f"Invalid transport selection '{pick}'. Choose '1' (native) or '2' (oauth).",
                next_action=f"Retry: stratosphere setup {instance}",
            )
        chosen_mode = "oauth" if pick == "2" else "native"

    if chosen_mode == "native":
        record_provider_progress(instance, outcome="awaiting_user", pending_step="native_auth", next_action=f"Run: stratosphere setup {instance}", completed_steps=completed, extra={"transport_mode": "native"}, state_root=root)
        return _setup_dot_native(reg, creds, instance, root=root, completed=completed)

    record_provider_progress(instance, outcome="awaiting_user", pending_step="oauth_ingress", next_action=f"Run: stratosphere setup {instance}", completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
    cfg = load_dots_bridge_config(instance, state_root=root)
    if not has_oauth_origin:
        # Resolve OAuth ingress prerequisites INLINE — never kick the user back to the dashboard!
        opts = discover_ingress_options(root)
        oc_info = opts.get("ocliv", {})
        if oc_info.get("installed"):
            ok_enr, enr_res = _ensure_ocliv_enrolled_inline(root, instance, completed)
            if not ok_enr and enr_res is not None:
                return enr_res
            opts = discover_ingress_options(root)
            oc_info = opts.get("ocliv", {})
            if oc_info.get("observed_edge_mode") == "wildcard":
                typer.echo(f"\n{instance} OAuth needs an origin-only HTTPS publication via Ocliv (target: 127.0.0.1:8798).")
                if typer.confirm(f"Authorize provisioning `stratosphere-{instance}` via Ocliv now?", default=True):
                    oc = configure_ocliv_ingress(roles=(instance,), state_root=root)
                    if oc.get("ok"):
                        pub_host = oc["hosts"][instance]
                        has_oauth_origin = True
                        completed.append("ocliv_dot_ingress_configured")
                    else:
                        res = SetupResult(
                            instance,
                            "failed",
                            completed_steps=completed,
                            pending_step="oauth_ingress",
                            error_code=oc.get("error_code"),
                            sanitized_error=oc.get("error"),
                            next_action=f"Retry: stratosphere setup {instance}",
                        )
                        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                        typer.echo(f"Ocliv ingress error: {res.sanitized_error}", err=True)
                        return res
            else:
                local_proxy_port = DOTS_UPSTREAM_OAUTH_PROXY_PORTS[instance]
                typer.echo(
                    f"\n{instance} OAuth can publish directly through your Ocliv relay "
                    f"({oc_info.get('relay') or detect_ocliv_relay_url(root) or 'configured relay'}) "
                    f"using a dedicated upstream-oauth MCP publication "
                    f"(local listener: 127.0.0.1:{local_proxy_port})."
                )
                typer.echo("Existing Ocliv publications and global relay settings will NOT be modified.")
                if typer.confirm(f"Authorize provisioning `stratosphere-{instance}` via Ocliv (`--auth upstream-oauth`) now?", default=True):
                    oc = configure_ocliv_upstream_oauth_publication(
                        instance,
                        local_proxy_port,
                        state_root=root,
                        verify_public=True,
                    )
                    if oc.get("ok"):
                        pub_host = oc["public_base_url"]
                        has_oauth_origin = True
                        completed.append("ocliv_upstream_oauth_configured")
                        cfg = load_dots_bridge_config(instance, state_root=root)
                    else:
                        res = SetupResult(
                            instance,
                            "failed",
                            completed_steps=completed,
                            pending_step="oauth_ingress",
                            error_code=oc.get("error_code"),
                            sanitized_error=oc.get("error"),
                            next_action=f"Retry: stratosphere setup {instance}",
                        )
                        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                        typer.echo(f"Ocliv upstream-oauth error: {res.sanitized_error}", err=True)
                        return res
                else:
                    res = SetupResult(instance, "awaiting_user", completed_steps=completed, pending_step="oauth_ingress", next_action="Run: stratosphere setup --resume")
                    record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                    return res
        else:
            if typer.confirm(f"\n{instance} OAuth requires an origin-only HTTPS hostname. Configure ingress inline now?", default=True):
                ing_res = setup_ingress(reg, creds, state_root=root)
                env_after = read_service_env(root)
                pub_host = env_after.get(DOTS_HOST_ENV_KEYS[instance], "").strip()
                has_oauth_origin = bool(pub_host and pub_host not in ("127.0.0.1", "localhost"))
                if has_oauth_origin:
                    completed.append("inline_ingress_configured")
                    cfg = load_dots_bridge_config(instance, state_root=root)
                else:
                    return SetupResult(
                        instance,
                        ing_res.outcome if ing_res else "blocked",
                        completed_steps=completed,
                        pending_step="oauth_ingress",
                        error_code=(ing_res.error_code if ing_res else "ingress_not_configured"),
                        next_action=f"Run: stratosphere setup {instance}",
                    )

    if not has_oauth_origin:
        res = SetupResult(instance, "blocked", pending_step="ingress", next_action=f"Run: stratosphere setup {instance}", error_code="ingress_not_configured")
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
        return res
    completed.append("ingress_configured")

    origin = pub_host.rstrip("/") if pub_host.startswith("https://") else f"https://{pub_host}"
    oauth_base = f"{origin}/oauth" if "/r/" in origin else origin
    if systemd_service_state(f"stratosphere-{instance}.service") not in ("active", "unavailable"):
        reload_systemd_services([f"stratosphere-{instance}.service"])

    try:
        subs = list_dots_subscriptions(instance, state_root=root)
    except Exception as exc:
        res = SetupResult(instance, "failed", completed_steps=completed, pending_step="bridge_health", next_action="Run: stratosphere doctor --fix", error_code="bridge_unreachable", sanitized_error=str(exc))
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res

    if not subs:
        typer.echo(f"\n=== {CONNECTION_SPEC_MAP[instance].label} ({instance}) ===")
        typer.echo("Step 1 — Configure this Dot connector in ChatGPT:")
        typer.echo(f"  MCP URL           : {origin}/mcp")
        typer.echo(f"  OAuth Client ID   : {cfg.get('client_id', 'dots-bridge')}")
        typer.echo(f"  Authorization URL : {oauth_base}/authorize")
        typer.echo(f"  Token URL         : {oauth_base}/token")
        typer.echo("  Auth Method       : OAuth 2.1 (PKCE S256)")
        typer.echo("  Required Scopes   : events:read messages:reply")
        _open_url("https://chatgpt.com/")

        # Stage A: Auto-configure ChatGPT's RFC 9207 stable redirect URI when unset (no manual copy-paste required!)
        cur_redir = (cfg.get("redirect_uri") or "").strip()
        if not cur_redir:
            auto_res = ensure_dots_bridge_stable_redirect_uri(instance, state_root=root, public_base_url=origin)
            if auto_res.get("ok"):
                cur_redir = str(auto_res.get("redirect_uri") or CHATGPT_STABLE_OAUTH_REDIRECT_URI)
                cfg = load_dots_bridge_config(instance, state_root=root)
                completed.append("redirect_uri_saved")
                completed.append("oauth_client_verified")
                typer.echo(
                    f"  OAuth Redirect URI: {cur_redir} (preconfigured automatically via RFC 9207 issuer identification)"
                )
            else:
                # Fallback: only prompt manually if RFC 9207 auto-configuration failed
                typer.echo(
                    f"\nAutomatic RFC 9207 stable callback verification failed ({auto_res.get('error')}). "
                    "Paste the exact OAuth Redirect URI shown by ChatGPT:",
                    err=True,
                )
                redir = typer.prompt("Paste the exact OAuth Redirect URI shown by ChatGPT (required)", default="").strip()
                ok_uri, uri_detail = validate_dots_redirect_uri(redir)
                if not ok_uri:
                    res = SetupResult(
                        instance,
                        "awaiting_user",
                        completed_steps=completed,
                        pending_step="dot_redirect_uri",
                        error_code="redirect_uri_required",
                        sanitized_error=uri_detail,
                        next_action=f"Copy the exact OAuth Redirect URI from ChatGPT, then run: stratosphere setup {instance}",
                    )
                    record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                    return res
                update_bridge_toml_atomic(Path(cfg["_config_path"]), {"redirect_uri": redir})
                sync_trusted_bridges_json(root)
                reload_systemd_services([f"stratosphere-{instance}.service"])
                cfg = load_dots_bridge_config(instance, state_root=root)
                completed.append("redirect_uri_saved")
                cli_ver = verify_dots_bridge_oauth_client(instance, state_root=root, public_base_url=origin)
                if not cli_ver.get("ok"):
                    res = SetupResult(
                        instance,
                        "failed",
                        completed_steps=completed,
                        pending_step="dot_redirect_uri",
                        error_code=cli_ver.get("error_code"),
                        sanitized_error=cli_ver.get("error"),
                        next_action=f"Verify redirect_uri and retry: stratosphere setup {instance}",
                    )
                    record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                    return res
                completed.append("oauth_client_verified")
        else:
            typer.echo(f"  OAuth Redirect URI: {cur_redir}")
            cli_ver = verify_dots_bridge_oauth_client(instance, state_root=root, public_base_url=origin)
            if not cli_ver.get("ok"):
                res = SetupResult(
                    instance,
                    "failed",
                    completed_steps=completed,
                    pending_step="dot_redirect_uri",
                    error_code=cli_ver.get("error_code"),
                    sanitized_error=cli_ver.get("error"),
                    next_action=f"Verify redirect_uri and retry: stratosphere setup {instance}",
                )
                record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                typer.echo(f"Dots Bridge OAuth client verification failed: {res.sanitized_error}", err=True)
                return res
            completed.append("oauth_client_verified")

        # Stage B: Require successful OAuth consent BEFORE presenting Dot subscription instructions
        oauth_ready = has_dots_bridge_oauth_grant(instance, state_root=root)
        if not oauth_ready:
            typer.echo("\nStep 2 — Complete OAuth authorization in ChatGPT:")
            typer.echo(f"  Registered Redirect URI : {cur_redir}")
            typer.echo("  Click Connect/Authorize in ChatGPT and approve the consent prompt with your bridge owner key.")
            typer.echo("  (If an existing ChatGPT connector requests a connection-specific callback like https://chatgpt.com/connector/oauth/..., update it below without recreating Ocliv.)")
            if typer.confirm("Does ChatGPT show a different connection-specific OAuth Redirect URI?", default=False):
                alt_redir = typer.prompt("Paste the exact OAuth Redirect URI shown by ChatGPT").strip()
                upd = set_dots_bridge_redirect_uri(instance, alt_redir, state_root=root, public_base_url=origin)
                if not upd.get("ok"):
                    res = SetupResult(
                        instance,
                        "awaiting_user",
                        completed_steps=completed,
                        pending_step="dot_redirect_uri",
                        error_code=upd.get("error_code"),
                        sanitized_error=upd.get("error"),
                        next_action=f"Verify the exact ChatGPT Redirect URI, then run: stratosphere setup {instance}",
                    )
                    record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
                    typer.echo(f"Could not register callback: {res.sanitized_error}", err=True)
                    return res
                cur_redir = str(upd.get("redirect_uri") or alt_redir)
                cfg = load_dots_bridge_config(instance, state_root=root)
                completed.append("redirect_uri_updated")
                typer.echo(f"  Updated Redirect URI to {cur_redir} and reloaded stratosphere-{instance}.service.")
            if typer.confirm("Reveal this bridge's one-time owner approval key locally for OAuth consent?", default=False):
                typer.echo(f"  Owner key: {cfg.get('owner_key', '')}")

            if typer.confirm("Poll for completed OAuth authorization now (up to 60s)?", default=True):
                deadline = time.monotonic() + 60.0
                while time.monotonic() < deadline:
                    if has_dots_bridge_oauth_grant(instance, state_root=root):
                        oauth_ready = True
                        break
                    time.sleep(2.0)

        if not oauth_ready:
            res = SetupResult(
                instance,
                "awaiting_user",
                completed_steps=completed,
                pending_step="dot_oauth_consent",
                next_action=f"Complete OAuth authorization in ChatGPT, then run: stratosphere setup {instance}",
            )
            record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, extra={"transport_mode": "oauth"}, state_root=root)
            return res
        completed.append("oauth_authorized")

        # Stage C: OAuth succeeded -> now present Dot subscription prompt and poll for subscription
        typer.echo("\nStep 3 — OAuth authorization succeeded! Send this exact prompt to your Dot to subscribe it:")
        typer.echo(f"\n  {DOTS_SUBSCRIPTION_PROMPT}\n")

        if typer.confirm("Poll for the resulting subscription now (up to 60s)?", default=True):
            deadline = time.monotonic() + 60.0
            while time.monotonic() < deadline:
                try:
                    subs = list_dots_subscriptions(instance, state_root=root)
                    if subs:
                        break
                except Exception:
                    pass
                time.sleep(2.0)

    if not subs:
        res = SetupResult(instance, "awaiting_user", completed_steps=completed, pending_step="dot_subscription", next_action=f"Send the subscription prompt to your Dot, then run: stratosphere setup {instance}")
        record_provider_progress(instance, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res
    completed.append("subscription_detected")

    chosen_sub = None
    if len(subs) > 1:
        typer.echo("Multiple subscriptions detected:")
        for idx, s in enumerate(subs, 1):
            typer.echo(f"  {idx}. id={s.get('id') or s.get('subscription_id')}  channel={s.get('channel', 'default')}")
        pick = typer.prompt("Select subscription number", type=int, default=1)
        if 1 <= pick <= len(subs):
            chosen_sub = str(subs[pick - 1].get("id") or subs[pick - 1].get("subscription_id"))

    enrolled = asyncio.run(enroll_dot_from_bridge(reg, creds, instance, alias=instance, subscription_id=chosen_sub, state_root=root))
    if not enrolled.get("ok"):
        res = SetupResult(instance, "failed", completed_steps=completed, error_code=enrolled.get("error_code"), sanitized_error=enrolled.get("error"), next_action=f"Retry: stratosphere setup {instance}")
        record_provider_progress(instance, outcome=res.outcome, pending_step="enroll", next_action=res.next_action, completed_steps=completed, state_root=root)
        return res

    completed.append("account_enrolled")
    return _run_and_report_qualification(reg, creds, enrolled["account_id"], instance, CONNECTION_SPEC_MAP[instance].label, completed, root)


def setup_poke(reg: Registry, creds: CredentialStore, *, state_root: Optional[Path] = None) -> SetupResult:
    """UX-R4-001 + STS-UX-R2-007: Provider-specific Poke setup (works on single-host Ocliv without Dots origins)."""
    root = state_root or state_root_dir()
    completed: list[str] = []
    env = read_service_env(root)
    poke_base = env.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL", "").strip()
    cb_host = env.get("STRATOSPHERE_INGRESS_HOST", "").strip()
    has_poke_ingress = poke_base.startswith("https://") or bool(cb_host and cb_host not in ("127.0.0.1", "localhost"))

    if not has_poke_ingress:
        opts = discover_ingress_options(root)
        if opts.get("ocliv", {}).get("installed"):
            ok_enr, enr_res = _ensure_ocliv_enrolled_inline(root, "poke", completed)
            if not ok_enr and enr_res is not None:
                return enr_res
            typer.echo("\nPoke needs an authenticated public MCP callback (compatible with existing single-host Ocliv).")
            if typer.confirm("Authorize provisioning ONLY `stratosphere-poke` via Ocliv targeting 127.0.0.1:8798?", default=True):
                oc = configure_ocliv_ingress(roles=("poke",), state_root=root)
                if not oc.get("ok"):
                    res = SetupResult("poke", "failed", pending_step="poke_ingress", error_code=oc.get("error_code"), sanitized_error=oc.get("error"), next_action="Run: stratosphere setup poke")
                    record_provider_progress("poke", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
                    typer.echo(f"Poke Ocliv ingress failed: {res.sanitized_error}", err=True)
                    return res
                completed.append("poke_ocliv_ingress_configured")
                has_poke_ingress = True

    if not has_poke_ingress:
        res = SetupResult("poke", "blocked", pending_step="ingress", next_action="Run: stratosphere setup poke (or stratosphere setup ingress)", error_code="ingress_not_configured")
        record_provider_progress("poke", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        typer.echo("Poke bidirectional callbacks require public HTTPS callback ingress. Run: stratosphere setup ingress")
        return res
    completed.append("ingress_configured")

    spec = CONNECTION_SPEC_MAP["poke"]
    acc, candidates = find_accounts_for_spec(reg, spec)
    if acc is None and len(candidates) > 1:
        acc = _select_existing_account("Poke", candidates)

    if acc is not None and acc.verification_status != VerificationState.REVOKED.value:
        acc_id = acc.account_id
        completed.append("account_reused")
        typer.echo(f"Reusing Poke account (alias: {acc.alias or 'poke'}).")
    else:
        typer.echo("\n=== Poke Setup ===")
        _open_url("https://poke.com/kitchen/api-keys")
        api_key = typer.prompt("Paste Poke V2 API key (hidden)", hide_input=True).strip()
        if not api_key:
            return SetupResult("poke", "awaiting_user", completed_steps=completed, pending_step="api_key", next_action="Run: stratosphere setup poke")
        adapter = build_adapters(reg, creds)["poke"]
        res_auth = asyncio.run(adapter.authenticate(AuthRequest(provider=Provider.POKE, alias="poke", credentials={"api_key": api_key, "callback_enabled": True})))
        if not res_auth.success or not res_auth.account_id:
            res = SetupResult("poke", "failed", completed_steps=completed, error_code=res_auth.error_code, sanitized_error=res_auth.error, next_action="Verify your Poke API key and retry: stratosphere setup poke")
            record_provider_progress("poke", outcome=res.outcome, pending_step="api_key", next_action=res.next_action, completed_steps=completed, state_root=root)
            typer.echo(f"Poke authentication failed: {res.sanitized_error}", err=True)
            return res
        acc_id = res_auth.account_id
        completed.append("account_enrolled")

    info = provision_poke_callback_info(reg, creds, acc_id)
    # UX-R5-003: Actively verify Poke's real public HTTPS callback endpoint, auth enforcement,
    # and private-route 403 denial BEFORE asking the user to register it in Poke!
    env_now = read_service_env(root)
    eff_poke_base = (
        env_now.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL")
        or env_now.get("STRATOSPHERE_PUBLIC_BASE_URL")
        or ""
    ).strip().rstrip("/")
    cb_check = verify_poke_public_callback(
        eff_poke_base,
        account_id=acc_id,
        callback_token=info["callback_token"],
    )
    if not cb_check["verified"]:
        res = SetupResult(
            target="poke",
            outcome="failed",
            account_id=acc_id,
            completed_steps=completed,
            pending_step="poke_public_callback_verification",
            next_action="Verify your Ocliv/ingress tunnel forwards to 127.0.0.1:8798 and re-run: stratosphere setup poke",
            error_code=cb_check.get("error_code") or "poke_public_callback_verification_failed",
            sanitized_error=f"Public Poke callback verification failed on {eff_poke_base}.",
        )
        record_provider_progress("poke", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=acc_id, state_root=root)
        typer.echo(res.sanitized_error, err=True)
        for c in cb_check.get("checks", []):
            typer.echo(f"  [{'OK' if c['ok'] else 'FAIL'}] {c['label']}: {c['url']} -> HTTP {c.get('status')}", err=True)
        return res
    completed.append("poke_public_callback_verified")

    ev = reg.get_verification_evidence(acc_id) or {}
    callback_seen = bool(ev.get("callback_last_seen_at") or ev.get("challenge_verified"))
    if not callback_seen:
        typer.echo("\nRegister this account-scoped MCP callback in Poke:")
        typer.echo(f"  Callback MCP URL: {info['callback_mcp_url']}")
        if typer.confirm("Reveal the callback Bearer token locally for registration?", default=False):
            typer.echo(f"  Bearer Token    : {info['callback_token']}")
        if not typer.confirm("Have you registered the callback in Poke and are ready to verify bidirectional replies?", default=True):
            res = SetupResult("poke", "awaiting_user", account_id=acc_id, completed_steps=completed, pending_step="callback_registration", next_action="Finish registering the callback URL in Poke, then run: stratosphere setup poke")
            record_provider_progress("poke", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=acc_id, state_root=root)
            return res

    return _run_and_report_qualification(reg, creds, acc_id, "poke", "Poke", completed, root)


def setup_beeper_provider(reg: Registry, creds: CredentialStore, key: str, *, state_root: Optional[Path] = None) -> SetupResult:
    """STS-UX-R2-006: Complete shared Beeper onboarding with searchable pagination & sender rediscovery."""
    root = state_root or state_root_dir()
    spec = CONNECTION_SPEC_MAP[key]
    completed: list[str] = []

    # Check existing account reuse first (STS-UX-R2-003)
    acc, candidates = find_accounts_for_spec(reg, spec)
    if acc is None and len(candidates) > 1:
        acc = _select_existing_account(spec.label, candidates)
    if acc is not None and acc.verification_status not in (VerificationState.REVOKED.value, VerificationState.DEGRADED.value):
        if typer.confirm(f"Reuse existing {spec.label} binding (alias: {acc.alias or key})?", default=True):
            completed.append("account_reused")
            return _run_and_report_qualification(reg, creds, acc.account_id, key, spec.label, completed, root)

    beeper_bin = Path.home() / ".local" / "bin" / "beeper-desktop.AppImage"
    if not beeper_bin.is_file() and not shutil.which("beeper"):
        installer = Path(__file__).resolve().parents[2] / "scripts" / "install-beeper-linux.sh"
        if installer.is_file() and typer.confirm("Beeper Desktop is not installed. Install the official free Linux AppImage now?", default=True):
            ir = subprocess.run(["bash", str(installer)], capture_output=False)
            if ir.returncode != 0:
                return SetupResult(key, "failed", error_code="beeper_install_failed", sanitized_error="Beeper installation failed", next_action="Retry: bash scripts/install-beeper-linux.sh")
        else:
            res = SetupResult(key, "blocked", pending_step="install_beeper", next_action="Install Beeper Desktop: bash scripts/install-beeper-linux.sh", error_code="beeper_not_installed")
            record_provider_progress(key, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res
    completed.append("beeper_installed")

    if not is_beeper_api_reachable():
        typer.echo("\nBeeper Desktop local API (http://127.0.0.1:23373) is not reachable yet.")
        if beeper_bin.is_file() and typer.confirm("Launch Beeper Desktop now?", default=True):
            subprocess.Popen([str(beeper_bin)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        typer.echo("In Beeper Desktop: sign in, connect your messaging account, and enable Settings -> Developers -> Desktop API.")
        if not typer.confirm("Continue once Desktop API is enabled?", default=True):
            res = SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="beeper_api", next_action=f"Enable Beeper Desktop API, then run: stratosphere setup {key}")
            record_provider_progress(key, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res

    token = get_shared_beeper_token(creds)
    if not token:
        token = typer.prompt("Paste Beeper Desktop API Bearer token (hidden; shared across Hark & Instinct)", hide_input=True).strip()
        if not token:
            return SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="beeper_token", next_action=f"Run: stratosphere setup {key}")
        save_shared_beeper_token(creds, token)

    try:
        chats = list_beeper_chats(token, provider=spec.provider)
    except Exception as exc:
        typer.echo(f"Could not enumerate Beeper chats: {exc}", err=True)
        if typer.confirm("Replace stored Beeper token (updates dependent Hark/Instinct bindings too)?", default=True):
            new_tok = typer.prompt("Paste new Beeper Desktop API Bearer token (hidden)", hide_input=True).strip()
            if new_tok:
                replace_shared_beeper_token(reg, creds, new_tok)
                token = new_tok
                chats = list_beeper_chats(token, provider=spec.provider)
            else:
                return SetupResult(key, "failed", completed_steps=completed, error_code="beeper_auth_failed", next_action=f"Run: stratosphere setup {key}")
        else:
            return SetupResult(key, "failed", completed_steps=completed, error_code="beeper_api_error", sanitized_error=str(exc), next_action=f"Run: stratosphere setup {key}")

    if not chats:
        res = SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="connect_messaging_network", next_action=f"Connect {spec.label}'s messaging network in Beeper, then run: stratosphere setup {key}")
        record_provider_progress(key, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
        return res

    # Searchable, paginated conversation picker (STS-UX-R2-006)
    page_size = 10
    page = 0
    query = ""
    selected: Optional[dict[str, Any]] = None
    while selected is None:
        filtered = [c for c in chats if not query or query in str(c.get("title") or "").lower() or query in str(c.get("network") or "").lower()]
        total_pages = max(1, (len(filtered) + page_size - 1) // page_size)
        page = max(0, min(page, total_pages - 1))
        chunk = filtered[page * page_size : (page + 1) * page_size]
        typer.echo(f"\n{spec.label} conversations (page {page + 1}/{total_pages}, {len(filtered)} matching):")
        for idx, c in enumerate(chunk, 1):
            typer.echo(f"  {idx}. {c.get('title') or '(untitled)'}  [{c.get('network')}]  account={c.get('accountID', '')}")
        cmd = typer.prompt("Enter number to select, 'n' next, 'p' prev, '/text' to filter, or 'q' to pause").strip()
        if cmd.lower() == "q":
            res = SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="select_chat", next_action=f"Run: stratosphere setup {key}")
            record_provider_progress(key, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res
        if cmd.lower() == "n" and page + 1 < total_pages:
            page += 1
            continue
        if cmd.lower() == "p" and page > 0:
            page -= 1
            continue
        if cmd.startswith("/"):
            query = cmd[1:].strip().lower()
            page = 0
            continue
        if cmd.isdigit() and 1 <= int(cmd) <= len(chunk):
            selected = chunk[int(cmd) - 1]

    chat_id = str(selected["id"])
    completed.append("chat_selected")

    # Sender discovery with guided message-and-refresh fallback (never forcing raw senderID entry!)
    candidates_s = discover_beeper_sender_candidates(token, chat_id)
    while not candidates_s:
        typer.echo(f"No agent reply has been observed in '{selected.get('title')}' yet to confirm the sender identity.")
        typer.echo("Send a harmless hello message to the agent in Beeper, wait for its reply, then press Enter to refresh.")
        if not typer.confirm("Refresh sender discovery now?", default=True):
            res = SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="discover_sender", next_action=f"Message the agent in Beeper, then run: stratosphere setup {key}")
            record_provider_progress(key, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res
        candidates_s = discover_beeper_sender_candidates(token, chat_id)

    if len(candidates_s) == 1:
        sender_id = candidates_s[0]["sender_id"]
        typer.echo(f"Discovered agent sender: {candidates_s[0]['display_name']} ({sender_id})")
        if not typer.confirm("Confirm this sender?", default=True):
            return SetupResult(key, "awaiting_user", completed_steps=completed, pending_step="confirm_sender", next_action=f"Run: stratosphere setup {key}")
    else:
        typer.echo("Multiple senders found in this conversation:")
        for idx, cand in enumerate(candidates_s, 1):
            typer.echo(f"  {idx}. {cand['display_name']} ({cand['sender_id']}) [{cand['source']}]")
        spick = typer.prompt("Confirm the agent's sender number", type=int)
        if not (1 <= spick <= len(candidates_s)):
            return SetupResult(key, "failed", completed_steps=completed, error_code="invalid_sender_selection", next_action=f"Run: stratosphere setup {key}")
        sender_id = candidates_s[spick - 1]["sender_id"]

    adapter = build_adapters(reg, creds)[spec.provider.value]
    res_auth = asyncio.run(
        adapter.authenticate(
            AuthRequest(
                provider=spec.provider,
                alias=spec.default_alias,
                credentials={"beeper_token": token, "chat_id": chat_id, "expected_sender_id": sender_id, "beeper_url": DEFAULT_BEEPER_URL},
            )
        )
    )
    if not res_auth.success or not res_auth.account_id:
        res = SetupResult(key, "failed", completed_steps=completed, error_code=res_auth.error_code, sanitized_error=res_auth.error, next_action=f"Retry: stratosphere setup {key}")
        record_provider_progress(key, outcome=res.outcome, pending_step="enroll", next_action=res.next_action, completed_steps=completed, state_root=root)
        return res
    completed.append("account_enrolled")
    return _run_and_report_qualification(reg, creds, res_auth.account_id, key, spec.label, completed, root)


def _ensure_spark_shared_ingress(root: Path, completed: list[str]) -> tuple[bool, Optional[SetupResult]]:
    """Ensure a shared origin-only HTTPS URL exists and is actively reachable for Gemini Spark accounts."""
    env = read_service_env(root)
    pub_url = env.get("STRATOSPHERE_PUBLIC_BASE_URL", "").strip().rstrip("/")
    cb_host = env.get("STRATOSPHERE_INGRESS_HOST", "").strip()
    if pub_url.startswith("https://") and cb_host and cb_host not in ("127.0.0.1", "localhost"):
        # Revalidate existing Spark ingress instead of assuming it remains reachable
        ver = verify_spark_public_ingress(pub_url)
        if not ver["verified"]:
            res = SetupResult(
                "spark",
                "failed",
                completed_steps=completed,
                pending_step="spark_public_ingress_verification",
                error_code=ver.get("error_code") or "spark_public_ingress_verification_failed",
                sanitized_error=f"Configured Spark HTTPS origin {pub_url} failed live ingress revalidation.",
                next_action="Repair your Tailscale Funnel / HTTPS ingress or run: stratosphere setup ingress",
            )
            record_provider_progress("spark", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            typer.echo(res.sanitized_error, err=True)
            for c in ver.get("checks", []):
                typer.echo(f"  [{'OK' if c['ok'] else 'FAIL'}] {c['label']}: {c['url']} -> HTTP {c.get('status')}", err=True)
            return False, res
        completed.append("ingress_configured")
        completed.append("spark_ingress_verified")
        return True, None

    # 1. Prefer Ocliv first when wildcard origin hosting is available (Tailscale/Cloudflare are NOT mandatory)
    opts = discover_ingress_options(root)
    oc_info = opts.get("ocliv", {})
    if oc_info.get("installed") and oc_info.get("observed_edge_mode") != "single-host":
        typer.echo("\nGemini Spark requires a shared origin-only HTTPS URL. Ocliv wildcard ingress is available:")
        if typer.confirm("Authorize provisioning `stratosphere-callbacks` via Ocliv targeting 127.0.0.1:8798?", default=True):
            oc = configure_ocliv_ingress(roles=("spark",), state_root=root)
            if oc.get("ok"):
                spark_origin = f"https://{oc['hosts']['spark']}"
                ver = verify_spark_public_ingress(spark_origin)
                if ver["verified"]:
                    completed.append("spark_ocliv_ingress_configured")
                    completed.append("ingress_configured")
                    completed.append("spark_ingress_verified")
                    return True, None
            res = SetupResult(
                "spark",
                "failed",
                completed_steps=completed,
                pending_step="spark_ingress",
                error_code=oc.get("error_code") or "spark_public_ingress_verification_failed",
                sanitized_error=oc.get("error") or "Ocliv Spark ingress verification failed.",
                next_action="Retry: stratosphere setup spark",
            )
            record_provider_progress("spark", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return False, res

    # 2. Fallback: authorized non-443 Tailscale Funnel port (e.g. :8443) if available
    ts = discover_tailscale_funnel()
    avail_ports = ts.get("available_spark_ports") or []
    if ts.get("installed") and ts.get("funnel_enabled") and ts.get("funnel_status_ok") and ts.get("dns_name") and avail_ports:
        chosen_port = 8443 if 8443 in avail_ports else avail_ports[0]
        candidate_origin = f"https://{ts['dns_name']}:{chosen_port}"
        typer.echo(f"\nGemini Spark requires a shared origin-only HTTPS URL. Authorized Tailscale Funnel candidate:")
        typer.echo(f"  {candidate_origin} -> http://127.0.0.1:8798 (restricted ingress proxy)")
        typer.echo("  Port 443 and existing Ocliv/Poke publications will NOT be modified.")
        if typer.confirm(f"Authorize enabling Tailscale Funnel on port {chosen_port} for Gemini Spark?", default=True):
            cfg_res = configure_tailscale_funnel_spark(port=chosen_port, state_root=root, verify_public=True)
            if not cfg_res.get("ok"):
                res = SetupResult(
                    "spark",
                    "failed",
                    completed_steps=completed,
                    pending_step="spark_ingress",
                    error_code=cfg_res.get("error_code"),
                    sanitized_error=cfg_res.get("error"),
                    next_action="Verify Tailscale Funnel permissions/reachability and retry: stratosphere setup spark",
                )
                record_provider_progress("spark", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
                typer.echo(f"Tailscale Funnel setup failed: {res.sanitized_error}", err=True)
                for c in cfg_res.get("checks", []):
                    typer.echo(f"  [{'OK' if c['ok'] else 'FAIL'}] {c['label']}: {c['url']} -> HTTP {c.get('status')}", err=True)
                return False, res
            completed.append("spark_tailscale_funnel_configured")
            completed.append("ingress_configured")
            completed.append("spark_ingress_verified")
            return True, None

    res = SetupResult(
        "spark",
        "blocked",
        pending_step="ingress",
        next_action="Configure shared origin-only HTTPS ingress (e.g. Tailscale Funnel :8443 or stratosphere setup ingress)",
        error_code="ingress_not_configured",
    )
    record_provider_progress("spark", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
    typer.echo("Gemini Spark requires public HTTPS ingress first. Run: stratosphere setup ingress")
    return False, res


def setup_spark(
    reg: Registry,
    creds: CredentialStore,
    *,
    state_root: Optional[Path] = None,
    alias: Optional[str] = None,
    add: bool = False,
) -> SetupResult:
    """Dynamic multi-account Gemini Spark setup with dedicated per-account Ocliv upstream-oauth publications.

    When Ocliv is installed (including single-host mode), selects/creates the Spark account FIRST
    and provisions its dedicated Ocliv `upstream-oauth` publication + loopback listener (8784+)
    without requiring Tailscale Funnel or Cloudflare. Falls back to shared origin-only ingress
    only if Ocliv is not installed or a shared origin is already explicitly configured.
    """
    root = state_root or state_root_dir()
    completed: list[str] = []

    env_now = read_service_env(root)
    pub_url_now = env_now.get("STRATOSPHERE_PUBLIC_BASE_URL", "").strip().rstrip("/")
    # STS-R15-015: When existing Spark accounts exist, select the account and management action
    # FIRST so inspect, disconnect, and local repair work even when public ingress is broken.
    # When enrolling the first account (no existing accounts to manage), check ingress availability first.
    existing_accs = reg.list_accounts(Provider.GEMINI_SPARK)
    target_acc: Optional[AccountIdentity] = None
    enroll_new_alias: Optional[str] = None

    cb_host_now = env_now.get("STRATOSPHERE_INGRESS_HOST", "").strip()
    has_shared_origin = bool(pub_url_now.startswith("https://") and cb_host_now and cb_host_now not in ("127.0.0.1", "localhost"))
    opts = discover_ingress_options(root)
    use_ocliv_per_account = bool(opts.get("ocliv", {}).get("installed")) and not has_shared_origin

    if not existing_accs and not use_ocliv_per_account:
        ok_ing, ing_res = _ensure_spark_shared_ingress(root, completed)
        if not ok_ing and ing_res is not None:
            return ing_res

    if alias:
        want = alias.strip()
        matched = [a for a in existing_accs if (a.alias or "").strip().lower() == want.lower()]
        if matched:
            if add:
                return SetupResult(
                    f"spark:{want}",
                    "failed",
                    completed_steps=completed,
                    error_code="duplicate_alias",
                    sanitized_error=f"A Gemini Spark account with alias '{want}' already exists.",
                    next_action=f"Use a unique alias or manage existing via: stratosphere setup spark --alias {want}",
                )
            target_acc = matched[0]
            completed.append("account_selected")
        else:
            enroll_new_alias = want
    elif add or not existing_accs:
        default_alias = "spark-personal" if not existing_accs else f"spark-{len(existing_accs) + 1}"
        enroll_new_alias = typer.prompt("Enter a unique alias for this Google / Gemini Spark account", default=default_alias).strip()
        if not enroll_new_alias:
            return SetupResult("spark", "awaiting_user", completed_steps=completed, pending_step="spark_alias", next_action="Run: stratosphere setup spark --add")
    else:
        typer.echo("\n=== Gemini Spark Connections ===")
        for idx, sa in enumerate(existing_accs, 1):
            row = inspect_account_state(reg, creds, sa, state_root=root)
            typer.echo(f"  {idx}. {sa.alias or sa.account_id:<22}  {row.state}  ({sa.account_id})")
        add_idx = len(existing_accs) + 1
        typer.echo(f"  {add_idx}. Add another Google account")
        pick = typer.prompt("Select a Spark connection or add another", type=int, default=add_idx)
        if pick == add_idx:
            default_alias = f"spark-{len(existing_accs) + 1}"
            enroll_new_alias = typer.prompt("Enter a unique alias for this Google / Gemini Spark account", default=default_alias).strip()
            if not enroll_new_alias:
                return SetupResult("spark", "awaiting_user", completed_steps=completed, pending_step="spark_alias", next_action="Run: stratosphere setup spark --add")
        elif 1 <= pick <= len(existing_accs):
            chosen = existing_accs[pick - 1]
            typer.echo(f"\nSelected: {chosen.alias or chosen.account_id} ({chosen.account_id})")
            typer.echo("  1. Verify / continue setup")
            typer.echo("  2. Reconnect (revoke stale OAuth grants & rotate Owner Approval Code)")
            typer.echo("  3. Disconnect this Spark account (leaves other Spark accounts and shared ingress intact)")
            act = typer.prompt("Choose action", default="1").strip()
            if act == "3":
                if typer.confirm(f"Disconnect Spark account '{chosen.alias or chosen.account_id}'?", default=False):
                    dinfo = disconnect_account(reg, creds, chosen.account_id, state_root=root)
                    typer.echo(f"Disconnected: {dinfo['alias'] or dinfo['account_id']}. {dinfo['note']}")
                    return SetupResult(f"spark:{chosen.alias or chosen.account_id}", "connected", account_id=chosen.account_id, completed_steps=["disconnected"], next_action="Run: stratosphere status")
                return SetupResult("spark", "awaiting_user", completed_steps=completed, pending_step="cancelled", next_action="Run: stratosphere setup spark")
            if act == "2":
                provision_spark_approval_code(reg, creds, chosen.account_id, rotate=True, state_root=root)
                completed.append("approval_code_rotated")
            target_acc = chosen
            completed.append("account_selected")
        else:
            return SetupResult("spark", "failed", completed_steps=completed, error_code="invalid_selection", next_action="Run: stratosphere setup spark")

    # Resolve ingress prerequisites ONLY after selecting an action that needs public ingress!
    if existing_accs and not use_ocliv_per_account:
        ok_ing, ing_res = _ensure_spark_shared_ingress(root, completed)
        if not ok_ing and ing_res is not None:
            return ing_res

    if target_acc is None:
        assert enroll_new_alias is not None
        typer.echo(f"\nNote: Gemini Connected App metadata does not independently verify your Google email/identity.")
        typer.echo(f"Please ensure your browser is signed into the exact Google account you want for '{enroll_new_alias}'.")
        typer.echo("Note: Not every Google account has Gemini Spark / Custom Connected App eligibility.")
        if not typer.confirm(f"Confirm enrolling '{enroll_new_alias}' for that Google account?", default=True):
            res = SetupResult(f"spark:{enroll_new_alias}", "awaiting_user", completed_steps=completed, pending_step="confirm_google_account", next_action=f"Run: stratosphere setup spark --alias {enroll_new_alias}")
            record_provider_progress(f"spark:{enroll_new_alias}", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, state_root=root)
            return res
        adapter = build_adapters(reg, creds)["gemini-spark"]
        res_auth = asyncio.run(
            adapter.authenticate(
                AuthRequest(
                    provider=Provider.GEMINI_SPARK,
                    alias=enroll_new_alias,
                    credentials={"connected_app_label": enroll_new_alias, "operator_confirmed_account": True},
                )
            )
        )
        if not res_auth.success or not res_auth.account_id:
            return SetupResult(
                f"spark:{enroll_new_alias}",
                "failed",
                completed_steps=completed,
                error_code=res_auth.error_code,
                sanitized_error=res_auth.error,
                next_action=f"Retry: stratosphere setup spark --alias {enroll_new_alias}",
            )
        acc_id = res_auth.account_id
        acc_alias = enroll_new_alias
        completed.append("account_enrolled")
    else:
        acc_id = target_acc.account_id
        acc_alias = target_acc.alias or acc_id

    if use_ocliv_per_account:
        spark_role = f"spark:{acc_alias}"
        ok_enr, enr_res = _ensure_ocliv_enrolled_inline(root, spark_role, completed)
        if not ok_enr and enr_res is not None:
            return enr_res
        opts = discover_ingress_options(root)
        spark_port = reserve_spark_publication_port(spark_role, account_id=acc_id, state_root=root)
        typer.echo(
            f"\nGemini Spark ({acc_alias}) can publish directly through your existing Ocliv relay "
            f"({opts.get('ocliv', {}).get('relay')}) using a dedicated upstream-oauth MCP publication "
            f"(local listener: 127.0.0.1:{spark_port})."
        )
        typer.echo("Existing Ocliv publications and global relay settings will NOT be modified.")
        if not typer.confirm(f"Authorize provisioning `stratosphere-spark-{acc_alias}` via Ocliv (`--auth upstream-oauth`) now?", default=True):
            res = SetupResult(
                target=spark_role,
                outcome="awaiting_user",
                account_id=acc_id,
                completed_steps=completed,
                pending_step="spark_ocliv_publication",
                next_action=f"Run: stratosphere setup spark --alias {acc_alias}",
            )
            record_provider_progress(spark_role, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=acc_id, state_root=root)
            return res
        oc = configure_ocliv_upstream_oauth_publication(
            spark_role,
            spark_port,
            service_name=f"stratosphere-spark-{acc_alias}",
            account_id=acc_id,
            state_root=root,
            verify_public=True,
        )
        if not oc.get("ok"):
            res = SetupResult(
                target=spark_role,
                outcome="failed",
                account_id=acc_id,
                completed_steps=completed,
                pending_step="spark_ocliv_publication",
                error_code=oc.get("error_code"),
                sanitized_error=oc.get("error"),
                next_action=f"Retry: stratosphere setup spark --alias {acc_alias}",
            )
            record_provider_progress(spark_role, outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=acc_id, state_root=root)
            typer.echo(f"Ocliv Spark publication failed: {res.sanitized_error}", err=True)
            return res
        completed.append("spark_ocliv_upstream_oauth_configured")

    # Never rotate approval code unnecessarily on re-runs (rotate=False)
    info = provision_spark_approval_code(reg, creds, acc_id, rotate=False, state_root=root)
    acc_now = reg.get_account(acc_id)
    assert acc_now is not None
    spark_row = inspect_account_state(reg, creds, acc_now, state_root=root)
    stages = spark_row.details.get("spark_stages", {})

    typer.echo(f"\n=== Gemini Spark ({acc_alias}) — Multi-Stage Readiness ===")
    typer.echo(f"  0. Overall stage              : {spark_row.state}")
    typer.echo(f"  1. OAuth authorization        : {'Authorized' if stages.get('oauth_authorized') else 'Pending'}")
    typer.echo(f"  2. Authenticated MCP tools    : {'Observed' if stages.get('mcp_tool_access') else 'Pending'}")
    typer.echo(f"  3. Manual task execution      : {'Verified' if stages.get('manual_instruction_verified') else 'Pending'}")
    typer.echo(f"  4. Autonomous native polling  : {'Verified' if stages.get('autonomous_native_polling') else 'Not yet configured (requires Gemini scheduled task)'}")

    if not stages.get("mcp_tool_access"):
        typer.echo(f"\nAdd this account-scoped Custom Connected App in Gemini for '{acc_alias}':")
        _open_url("https://gemini.google.com/")
        typer.echo(f"  MCP URL: {info['mcp_url']}")
        if typer.confirm("Reveal one-time Owner Approval Code locally for the browser consent page?", default=True):
            typer.echo(f"  Owner Approval Code: {info['oauth_approval_code']}")
        typer.echo("\nCopy-ready Spark prompt to establish tool access & task polling:")
        typer.echo(f"\n  {SPARK_POLLING_PROMPT}\n")
        res = SetupResult(
            target=f"spark:{acc_alias}",
            outcome="awaiting_user",
            account_id=acc_id,
            completed_steps=completed,
            pending_step="spark_oauth_and_heartbeat",
            next_action=f"Connect the Custom App in Gemini for '{acc_alias}' and invoke report_spark_status, then run: stratosphere setup spark --alias {acc_alias}",
        )
        record_provider_progress(f"spark:{acc_alias}", outcome=res.outcome, pending_step=res.pending_step, next_action=res.next_action, completed_steps=completed, account_id=acc_id, state_root=root)
        return res

    completed.append("mcp_tool_access_observed")
    return _run_and_report_qualification(reg, creds, acc_id, f"spark:{acc_alias}", f"Gemini Spark ({acc_alias})", completed, root)


def setup_antigravity(
    reg: Registry,
    creds: CredentialStore,
    *,
    state_root: Optional[Path] = None,
    alias: Optional[str] = None,
    add: bool = False,
    api_key: Optional[str] = None,
    google_agent: Optional[str] = None,
) -> SetupResult:
    """Guided setup for Google GenAI Interactions API / Antigravity managed agents."""
    from .adapters.google_genai_interactions import DEFAULT_MANAGED_AGENT, GoogleGenAIInteractionsAdapter

    root = state_root or state_root_dir()
    eff_alias = (alias or "").strip() or "antigravity"
    existing = [a for a in reg.list_accounts(Provider.GOOGLE_GENAI_INTERACTIONS) if (a.alias or "").lower() == eff_alias.lower()]
    if existing and not add:
        acc = existing[0]
        adapter = GoogleGenAIInteractionsAdapter(reg, creds)
        vres = asyncio.run(adapter.verify_account(acc.account_id, run_challenge=False))
        typer.echo(
            f"Google GenAI Interactions account '{eff_alias}' ({acc.account_id}) is already configured "
            f"(status={acc.verification_status}, sdk_ready={vres.details.get('sdk_client_ready', False)})."
        )
        return SetupResult(
            "antigravity",
            "configured" if vres.details.get("sdk_client_ready") else "awaiting_user",
            account_id=acc.account_id,
            completed_steps=["account_configured"],
            next_action=f"Send a task with: stratosphere send {eff_alias} \"...\" --wait",
        )

    typer.echo("\n=== Google GenAI Interactions / Antigravity Setup ===")
    typer.echo("Note: This uses Google's GenAI Interactions API (v1beta) — separate from Gemini Spark OAuth/MCP.")
    typer.echo("Requires the optional 'google-genai' SDK (pip install 'stratosphere[genai]') and preview agent access.")

    eff_key = (api_key or os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY") or "").strip()
    if not eff_key:
        eff_key = typer.prompt("Google GenAI API key", hide_input=True).strip()
    if not eff_key:
        return SetupResult("antigravity", "failed", error_code="missing_credentials", sanitized_error="Google GenAI API key is required.")

    eff_agent = (google_agent or "").strip()
    if not eff_agent:
        eff_agent = typer.prompt("Managed agent identifier", default=DEFAULT_MANAGED_AGENT).strip() or DEFAULT_MANAGED_AGENT

    adapter = GoogleGenAIInteractionsAdapter(reg, creds)
    res = asyncio.run(
        adapter.authenticate(
            AuthRequest(
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                alias=eff_alias,
                credentials={"api_key": eff_key, "agent": eff_agent},
            )
        )
    )
    if not res.success or not res.account_id:
        typer.echo(f"Enrollment failed: {res.error}", err=True)
        return SetupResult("antigravity", "failed", error_code=res.error_code, sanitized_error=res.error or "Enrollment failed.")

    vres = asyncio.run(adapter.verify_account(res.account_id, run_challenge=False))
    completed = ["credentials_encrypted", "account_enrolled"]
    if vres.details.get("sdk_client_ready"):
        completed.append("sdk_client_ready")
        typer.echo(f"Configured '{eff_alias}' ({res.account_id}) for agent '{eff_agent}'.")
    else:
        typer.echo(
            f"Configured '{eff_alias}' ({res.account_id}), but SDK check reported: {vres.error_code or 'unavailable'} — {vres.error_message or ''}",
            err=True,
        )
    return SetupResult(
        "antigravity",
        "configured" if vres.details.get("sdk_client_ready") else "awaiting_user",
        account_id=res.account_id,
        completed_steps=completed,
        error_code=vres.error_code,
        next_action=f"Run 'stratosphere verify {eff_alias} --challenge' when explicitly authorized to live-qualify.",
    )


def setup_gemini_web(
    reg: Registry,
    creds: CredentialStore,
    *,
    state_root: Optional[Path] = None,
    alias: Optional[str] = None,
    add: bool = False,
    profile_ref: Optional[str] = None,
) -> SetupResult:
    """Opt-in setup for consumer Gemini Apps Web Tasks (disabled by default until qualified)."""
    from .adapters.gemini_apps_web import GeminiAppsWebAdapter

    eff_alias = (alias or "").strip() or "gemini-web"
    eff_profile = (profile_ref or eff_alias).strip()
    existing = [a for a in reg.list_accounts(Provider.GEMINI_APPS_WEB) if (a.alias or "").lower() == eff_alias.lower()]
    if existing and not add:
        acc = existing[0]
        typer.echo(f"Gemini Apps Web account '{eff_alias}' ({acc.account_id}) is already enrolled (status={acc.verification_status}).")
        return SetupResult(
            "gemini-web",
            "awaiting_user",
            account_id=acc.account_id,
            completed_steps=["profile_configured"],
            next_action=f"Run preflight via: stratosphere verify {eff_alias}",
        )

    typer.echo("\n=== Gemini Apps Web Tasks (Experimental Opt-In) ===")
    typer.echo("Uses ONLY your consumer Gemini Apps subscription via a dedicated mode-0700 Chrome profile.")
    typer.echo("Disabled by default for generic routing until preflight, extra-usage OFF, and qualification pass.")
    adapter = GeminiAppsWebAdapter(reg, creds)
    res = asyncio.run(
        adapter.authenticate(
            AuthRequest(
                provider=Provider.GEMINI_APPS_WEB,
                alias=eff_alias,
                credentials={"profile_ref": eff_profile, "opt_in_enabled": False},
            )
        )
    )
    if not res.success or not res.account_id:
        typer.echo(f"Enrollment failed: {res.error}", err=True)
        return SetupResult("gemini-web", "failed", error_code=res.error_code, sanitized_error=res.error or "Enrollment failed.")
    typer.echo(f"Enrolled '{eff_alias}' ({res.account_id}) with dedicated profile '{eff_profile}' (opt-in disabled).")
    return SetupResult(
        "gemini-web",
        "awaiting_user",
        account_id=res.account_id,
        completed_steps=["profile_configured"],
        next_action=f"Verify extra-usage is OFF, start the local worker, and run: stratosphere verify {eff_alias}",
    )


def run_setup(
    reg: Registry,
    creds: CredentialStore,
    target: Optional[str] = None,
    *,
    resume: bool = False,
    alias: Optional[str] = None,
    add: bool = False,
    state_root: Optional[Path] = None,
) -> Optional[SetupResult]:
    root = state_root or state_root_dir()
    saved_transport: Optional[str] = None
    if resume and not target:
        st = load_onboarding_state(root)
        target = st.get("last_target")
        if target:
            prov_st = (st.get("providers") or {}).get(target) or {}
            saved_transport = prov_st.get("transport_mode")
            typer.echo(f"Resuming setup for: {target}" + (f" (transport={saved_transport})" if saved_transport else ""))
        else:
            typer.echo("No interrupted setup session found; opening setup menu.")

    def _dispatch(key: str, *, disp_alias: Optional[str] = None, disp_add: bool = False, disp_transport: Optional[str] = None) -> SetupResult:
        k = key.strip().lower()
        try:
            if k == "ingress":
                return setup_ingress(reg, creds, state_root=root)
            if k == "muse":
                return setup_muse(reg, creds, state_root=root)
            if k in ALLOWED_DOTS_INSTANCES:
                return setup_dot(reg, creds, k, state_root=root, transport_mode=disp_transport)
            if k == "poke":
                return setup_poke(reg, creds, state_root=root)
            if k in ("hark", "instinct"):
                return setup_beeper_provider(reg, creds, k, state_root=root)
            if k == "spark":
                return setup_spark(reg, creds, state_root=root, alias=disp_alias, add=disp_add)
            if k in ("antigravity", "google-genai-interactions", "genai"):
                return setup_antigravity(reg, creds, state_root=root, alias=disp_alias, add=disp_add)
            if k in ("gemini-web", "gemini-apps-web"):
                return setup_gemini_web(reg, creds, state_root=root, alias=disp_alias, add=disp_add)
            if k.startswith("spark:"):
                return setup_spark(reg, creds, state_root=root, alias=key.split(":", 1)[1].strip(), add=disp_add)
            # Match an enrolled Spark alias directly (e.g. `stratosphere setup spark-personal`)
            spark_by_alias = [a for a in reg.list_accounts(Provider.GEMINI_SPARK) if (a.alias or "").strip().lower() == k]
            if spark_by_alias:
                return setup_spark(reg, creds, state_root=root, alias=spark_by_alias[0].alias, add=False)
            if k == "fasho":
                typer.echo("Fasho is blocked awaiting canonical product identification.")
                return SetupResult("fasho", "blocked", error_code="product_unidentified", next_action="Provide canonical Fasho product URL or name.")
            typer.echo(f"Unknown setup target '{key}'. Valid targets: ingress, {', '.join(s.key for s in CONNECTION_SPECS)}", err=True)
            return SetupResult(k, "failed", error_code="unknown_target", sanitized_error=f"Unknown setup target '{key}'")
        except KeyboardInterrupt:
            typer.echo("\nSetup interrupted. Progress was saved — resume with: stratosphere setup --resume")
            return SetupResult(k, "awaiting_user", pending_step="interrupted", next_action="Run: stratosphere setup --resume")

    if target:
        return _dispatch(target, disp_alias=alias, disp_add=add, disp_transport=saved_transport)

    last_result: Optional[SetupResult] = None
    while True:
        rows = _print_dashboard(reg, creds, state_root=root)
        typer.echo("  i. Configure public HTTPS ingress (Ocliv / Cloudflared / manual)")
        typer.echo("  q. Quit")
        try:
            choice = typer.prompt("\nSelect a number, provider key, 'i' for ingress, or 'q' to quit", default="q").strip().lower()
        except (EOFError, KeyboardInterrupt):
            typer.echo("")
            break
        if choice in ("q", "quit", "exit"):
            break
        if choice in ("i", "ingress"):
            last_result = _dispatch("ingress")
            continue
        if choice.isdigit():
            idx = int(choice)
            if 1 <= idx <= len(rows):
                last_result = _dispatch(rows[idx - 1].key)
                continue
        last_result = _dispatch(choice)
    return last_result
