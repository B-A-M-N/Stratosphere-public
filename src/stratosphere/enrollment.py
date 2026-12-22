"""Shared enrollment, target resolution, ingress configuration, and qualification operations.

Reused by both the guided `stratosphere setup` wizard and the existing CLI commands
without introducing a second account registry or a new provider abstraction.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import secrets
import shutil
import socket
import stat
import subprocess
import tempfile
import time
import tomllib
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

import httpx

from .adapters.gemini_apps_web import GeminiAppsWebAdapter
from .adapters.gemini_spark import GeminiSparkAdapter
from .adapters.google_genai_interactions import GoogleGenAIInteractionsAdapter
from .adapters.hark import HarkAdapter
from .adapters.instinct import InstinctAdapter
from .adapters.meta_muse import MuseAdapter, _default_muse_binary
from .adapters.openai_dots import DotsAdapter
from .adapters.poke import PokeAdapter
from .adapters.stubs import StubAdapter
from .credentials import CredentialStore
from .models import (
    AccountIdentity,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    HistoryRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VerificationState,
)
from .registry import Registry

ALLOWED_DOTS_INSTANCES = ("dot-personal", "dot-business-1", "dot-business-2")
DOTS_INSTANCE_PORTS = {
    "dot-personal": 8771,
    "dot-business-1": 8772,
    "dot-business-2": 8773,
}
DOTS_HOST_ENV_KEYS = {
    "dot-personal": "STRATOSPHERE_DOT_PERSONAL_HOST",
    "dot-business-1": "STRATOSPHERE_DOT_BUSINESS_1_HOST",
    "dot-business-2": "STRATOSPHERE_DOT_BUSINESS_2_HOST",
}

HARK_ALLOWED_NETWORKS = {"google messages", "rcs", "android sms", "gmessages"}
INSTINCT_ALLOWED_NETWORKS = {"imessage", "whatsapp", "sms", "rcs", "google messages", "android sms", "gmessages"}

SHARED_BEEPER_CRED_REF = "shared:beeper"
DEFAULT_BEEPER_URL = "http://127.0.0.1:23373"


@dataclass(frozen=True)
class ConnectionSpec:
    key: str
    label: str
    provider: Provider
    default_alias: str
    bridge_instance: Optional[str] = None
    requires_ingress: bool = False
    requires_beeper: bool = False
    blocked_reason: Optional[str] = None


CONNECTION_SPECS: tuple[ConnectionSpec, ...] = (
    ConnectionSpec("muse", "Meta Muse", Provider.META_MUSE, "muse"),
    ConnectionSpec("dot-personal", "OpenAI Dot — Personal", Provider.OPENAI_DOTS, "dot-personal", bridge_instance="dot-personal", requires_ingress=True),
    ConnectionSpec("dot-business-1", "OpenAI Dot — Business 1", Provider.OPENAI_DOTS, "dot-business-1", bridge_instance="dot-business-1", requires_ingress=True),
    ConnectionSpec("dot-business-2", "OpenAI Dot — Business 2", Provider.OPENAI_DOTS, "dot-business-2", bridge_instance="dot-business-2", requires_ingress=True),
    ConnectionSpec("poke", "Poke", Provider.POKE, "poke", requires_ingress=True),
    ConnectionSpec("hark", "Hark", Provider.HARK, "hark", requires_beeper=True),
    ConnectionSpec("instinct", "Instinct", Provider.INSTINCT, "instinct", requires_beeper=True),
    ConnectionSpec("spark", "Gemini Spark", Provider.GEMINI_SPARK, "spark", requires_ingress=True),
    ConnectionSpec("fasho", "Fasho", Provider.FASHO, "fasho", blocked_reason="Awaiting canonical product identification"),
)

CONNECTION_SPEC_MAP: dict[str, ConnectionSpec] = {s.key: s for s in CONNECTION_SPECS}
QUALIFIABLE_KEYS: tuple[str, ...] = tuple(s.key for s in CONNECTION_SPECS if s.blocked_reason is None)


class TargetResolutionError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class TargetNotFoundError(TargetResolutionError):
    def __init__(self, target: str):
        super().__init__("target_not_found", f"No enrolled account or agent matches '{target}'. Run 'stratosphere status' to see available targets.")


class AmbiguousTargetError(TargetResolutionError):
    def __init__(self, target: str, matches: list[str]):
        super().__init__("ambiguous_target", f"Target '{target}' is ambiguous (matches: {', '.join(matches)}). Use a unique alias or internal ID.")


@dataclass
class ConnectionReadiness:
    key: str
    label: str
    provider: str
    state: str
    account_id: Optional[str] = None
    agent_id: Optional[str] = None
    alias: Optional[str] = None
    next_action: str = ""
    details: dict[str, Any] = field(default_factory=dict)


def state_root_dir() -> Path:
    return Path(os.environ.get("STRATOSPHERE_STATE_DIR", str(Path.home() / ".stratosphere")))


def build_adapters(reg: Registry, creds: CredentialStore) -> dict[str, Any]:
    return {
        "openai-dots": DotsAdapter(reg, creds),
        "meta-muse": MuseAdapter(reg, creds),
        "poke": PokeAdapter(reg, creds),
        "hark": HarkAdapter(reg, creds),
        "instinct": InstinctAdapter(reg, creds),
        "gemini-spark": GeminiSparkAdapter(reg, creds),
        "google-genai-interactions": GoogleGenAIInteractionsAdapter(reg, creds),
        "gemini-apps-web": GeminiAppsWebAdapter(reg, creds),
        "fasho": StubAdapter(Provider.FASHO, reg, creds),
    }


def resolve_account_target(reg: Registry, target: str) -> AccountIdentity:
    """Resolve an account by exact account_id, unambiguous alias, or canonical provider key."""
    raw = (target or "").strip()
    if not raw:
        raise TargetNotFoundError(target)

    # 1. Exact internal account_id
    exact = reg.get_account(raw)
    if exact is not None:
        return exact

    # 2. Exact agent_id -> owning account
    ag = reg.get_agent(raw)
    if ag is not None:
        owner = reg.get_account(ag.account_id)
        if owner is not None:
            return owner

    all_accs = reg.list_accounts()
    low = raw.lower()

    # 3. Exact case-insensitive alias match
    alias_matches = [a for a in all_accs if (a.alias or "").strip().lower() == low]
    if len(alias_matches) == 1:
        return alias_matches[0]
    if len(alias_matches) > 1:
        raise AmbiguousTargetError(raw, [f"{a.alias} ({a.account_id})" for a in alias_matches])

    # 4. Canonical connection key match (e.g. 'muse' -> single meta-muse account, 'spark' -> single gemini-spark account)
    spec = CONNECTION_SPEC_MAP.get(low)
    if spec is not None:
        if spec.bridge_instance:
            port = DOTS_INSTANCE_PORTS[spec.bridge_instance]
            dot_matches = [
                a for a in all_accs
                if a.provider == Provider.OPENAI_DOTS and (
                    (a.binding_id and f":{port}|" in a.binding_id)
                    or (a.alias or "").lower() == spec.bridge_instance
                )
            ]
            if len(dot_matches) == 1:
                return dot_matches[0]
            if len(dot_matches) > 1:
                raise AmbiguousTargetError(raw, [f"{a.alias} ({a.account_id})" for a in dot_matches])
        else:
            prov_matches = [a for a in all_accs if a.provider == spec.provider]
            if len(prov_matches) == 1:
                return prov_matches[0]
            if len(prov_matches) > 1:
                raise AmbiguousTargetError(raw, [f"{a.alias} ({a.account_id})" for a in prov_matches])

    raise TargetNotFoundError(raw)


def resolve_agent_target(reg: Registry, target: str) -> AgentIdentity:
    """Resolve an agent by exact agent_id, unambiguous account alias, account_id, or canonical key."""
    raw = (target or "").strip()
    if not raw:
        raise TargetNotFoundError(target)

    # 1. Exact internal agent_id
    ag = reg.get_agent(raw)
    if ag is not None:
        return ag

    # 2. Resolve owning account via alias/key/account_id
    acc = resolve_account_target(reg, raw)
    ags = reg.list_agents(acc.account_id)
    if len(ags) == 1:
        return ags[0]
    if len(ags) > 1:
        raise AmbiguousTargetError(raw, [a.agent_id for a in ags])
    raise TargetNotFoundError(raw)


# --- Service environment & bridge TOML helpers ---

def read_service_env(state_root: Optional[Path] = None) -> dict[str, str]:
    root = state_root or state_root_dir()
    env_file = root / "service.env"
    data: dict[str, str] = {}
    if not env_file.is_file():
        return data
    for line in env_file.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        k, v = s.split("=", 1)
        data[k.strip()] = v.strip().strip('"').strip("'")
    return data


def write_service_env_atomic(updates: dict[str, str], state_root: Optional[Path] = None) -> Path:
    root = state_root or state_root_dir()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    env_file = root / "service.env"
    existing = read_service_env(root)
    if "STRATOSPHERE_API_TOKEN" not in existing and "STRATOSPHERE_API_TOKEN" not in updates:
        existing["STRATOSPHERE_API_TOKEN"] = secrets.token_urlsafe(32)
    merged = {**existing, **updates}
    lines = ["# Private Stratosphere local service environment (mode 600)"]
    for k, v in merged.items():
        lines.append(f"{k}={v}")
    content = "\n".join(lines) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".service.env.", dir=str(root))
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.replace(tmp_name, env_file)
        os.chmod(env_file, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return env_file


_HOST_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$")


def normalize_public_hostname(raw: str) -> str:
    s = (raw or "").strip()
    if not s:
        raise ValueError("Hostname cannot be empty")
    if "://" in s:
        p = urlsplit(s)
        if p.scheme != "https" or p.path not in ("", "/") or p.query or p.fragment:
            raise ValueError(f"Expected a pure HTTPS origin or hostname with no path: {raw}")
        s = p.hostname or ""
    else:
        if "/" in s or "?" in s or "#" in s or ":" in s:
            raise ValueError(f"Hostname must not include path, query, or port: {raw}")
    s = s.lower().rstrip(".")
    if not _HOST_RE.match(s):
        raise ValueError(f"Invalid public hostname: {raw}")
    return s


def validate_four_hostnames(
    callbacks_host: str,
    dot_personal_host: str,
    dot_business_1_host: str,
    dot_business_2_host: str,
) -> dict[str, str]:
    """Validate that all four public HTTPS hostnames are valid, origin-only, and strictly distinct."""
    norm = {
        "callbacks": normalize_public_hostname(callbacks_host),
        "dot-personal": normalize_public_hostname(dot_personal_host),
        "dot-business-1": normalize_public_hostname(dot_business_1_host),
        "dot-business-2": normalize_public_hostname(dot_business_2_host),
    }
    if len(set(norm.values())) != 4:
        raise ValueError("All four public HTTPS hostnames (callbacks + 3 Dots) must be strictly distinct.")
    return norm


def update_bridge_toml_atomic(cfg_path: Path, updates: dict[str, str]) -> dict[str, Any]:
    """Update top-level string keys in bridge.toml atomically while preserving all secrets and 0600 mode."""
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Missing bridge config: {cfg_path}")
    raw_lines = cfg_path.read_text(encoding="utf-8").splitlines()
    seen: set[str] = set()
    out_lines: list[str] = []
    for line in raw_lines:
        stripped = line.strip()
        matched_key = None
        for k in updates:
            if re.match(rf"^{re.escape(k)}\s*=", stripped):
                matched_key = k
                break
        if matched_key is not None:
            val = updates[matched_key]
            out_lines.append(f'{matched_key} = {json.dumps(val)}')
            seen.add(matched_key)
        else:
            out_lines.append(line)
    for k, val in updates.items():
        if k not in seen:
            out_lines.append(f'{k} = {json.dumps(val)}')
    content = "\n".join(out_lines) + "\n"
    # Validate TOML before replacing
    parsed = tomllib.loads(content)
    fd, tmp_name = tempfile.mkstemp(prefix=".bridge.toml.", dir=str(cfg_path.parent))
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(content)
        os.replace(tmp_name, cfg_path)
        os.chmod(cfg_path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return parsed


def sync_trusted_bridges_json(state_root: Optional[Path] = None) -> Path:
    root = state_root or state_root_dir()
    trusted: dict[str, Any] = {}
    for inst in ALLOWED_DOTS_INSTANCES:
        cfg_path = root / "dots-bridges" / inst / "bridge.toml"
        if not cfg_path.is_file():
            continue
        with cfg_path.open("rb") as fh:
            cfg = tomllib.load(fh)
        port = int(cfg.get("port", DOTS_INSTANCE_PORTS[inst]))
        trusted[inst] = {
            "bridge_url": f"http://127.0.0.1:{port}",
            "api_key": cfg.get("api_key", ""),
            "public_base_url": cfg.get("public_base_url", f"http://127.0.0.1:{port}"),
        }
    out_path = root / "trusted_bridges.json"
    fd, tmp_name = tempfile.mkstemp(prefix=".trusted_bridges.", dir=str(root))
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(trusted, fh, indent=2)
        os.replace(tmp_name, out_path)
        os.chmod(out_path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return out_path


def reload_systemd_services(services: list[str]) -> dict[str, str]:
    """Reload only the specified systemd --user services if systemctl is available."""
    results: dict[str, str] = {}
    if not shutil.which("systemctl"):
        return {s: "systemctl_unavailable" for s in services}
    for svc in services:
        r = subprocess.run(["systemctl", "--user", "restart", svc], capture_output=True, text=True)
        results[svc] = "restarted" if r.returncode == 0 else f"error: {r.stderr.strip() or r.returncode}"
    return results


def systemd_service_state(service: str) -> str:
    if not shutil.which("systemctl"):
        return "unavailable"
    r = subprocess.run(["systemctl", "--user", "is-active", service], capture_output=True, text=True)
    return (r.stdout or "").strip() or "inactive"


def apply_ingress_config(
    callbacks_host: str,
    dot_personal_host: str,
    dot_business_1_host: str,
    dot_business_2_host: str,
    *,
    state_root: Optional[Path] = None,
    reload_services: bool = True,
) -> dict[str, Any]:
    """Atomically apply the 4-hostname public ingress configuration across service.env, bridge.toml, and tunnel template."""
    root = state_root or state_root_dir()
    hosts = validate_four_hostnames(callbacks_host, dot_personal_host, dot_business_1_host, dot_business_2_host)

    write_service_env_atomic(
        {
            "STRATOSPHERE_PUBLIC_BASE_URL": f"https://{hosts['callbacks']}",
            "STRATOSPHERE_INGRESS_HOST": hosts["callbacks"],
            "STRATOSPHERE_DOT_PERSONAL_HOST": hosts["dot-personal"],
            "STRATOSPHERE_DOT_BUSINESS_1_HOST": hosts["dot-business-1"],
            "STRATOSPHERE_DOT_BUSINESS_2_HOST": hosts["dot-business-2"],
        },
        state_root=root,
    )

    updated_bridges: list[str] = []
    for inst in ALLOWED_DOTS_INSTANCES:
        cfg_path = root / "dots-bridges" / inst / "bridge.toml"
        if cfg_path.is_file():
            update_bridge_toml_atomic(cfg_path, {"public_base_url": f"https://{hosts[inst]}"})
            updated_bridges.append(inst)

    sync_trusted_bridges_json(root)

    # Write ready-to-use cloudflared ingress example pointing strictly at 127.0.0.1:8798
    cf_path = root / "cloudflared-ingress.example.yml"
    cf_yaml = (
        "# Generated by Stratosphere setup ingress (points strictly to 127.0.0.1:8798)\n"
        "tunnel: <YOUR_TUNNEL_UUID>\n"
        "credentials-file: ~/.cloudflared/<YOUR_TUNNEL_UUID>.json\n\n"
        "ingress:\n"
        f"  - hostname: {hosts['callbacks']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-personal']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-business-1']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-business-2']}\n"
        "    service: http://127.0.0.1:8798\n"
        "  - service: http_status:404\n"
    )
    cf_path.write_text(cf_yaml, encoding="utf-8")
    os.chmod(cf_path, 0o600)

    reloaded: dict[str, str] = {}
    if reload_services:
        svcs = ["stratosphere.service", "stratosphere-ingress-proxy.service"]
        for inst in updated_bridges:
            svcs.append(f"stratosphere-{inst}.service")
        reloaded = reload_systemd_services(svcs)

    return {
        "hosts": hosts,
        "updated_bridges": updated_bridges,
        "cloudflared_template": str(cf_path),
        "reloaded_services": reloaded,
    }


def _ocliv_publications_path(state_root: Optional[Path] = None) -> Path:
    return (state_root or state_root_dir()) / "ocliv_publications.json"


def load_ocliv_publications(state_root: Optional[Path] = None) -> dict[str, Any]:
    p = _ocliv_publications_path(state_root)
    if not p.is_file():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_ocliv_publications(data: dict[str, Any], state_root: Optional[Path] = None) -> Path:
    root = state_root or state_root_dir()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    p = _ocliv_publications_path(root)
    fd, tmp_name = tempfile.mkstemp(prefix=".ocliv_pubs.", dir=str(root))
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2)
        os.replace(tmp_name, p)
        os.chmod(p, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return p


def discover_ingress_options(state_root: Optional[Path] = None) -> dict[str, Any]:
    """Detect available authorized ingress tools (Ocliv primary, plus cloudflared/tailscale/ngrok)
    and inspect Ocliv version, relay/device identity, and observed edge mode without modifying state."""
    root = state_root or state_root_dir()
    tools = {t: shutil.which(t) for t in ("ocliv", "cloudflared", "tailscale", "ngrok")}

    iso_ocliv_bin, iso_ocliv_env, _iso_cfg_dir, _iso_unit_prefix = stratosphere_ocliv_command_context(root)
    ocliv_bin_eff = iso_ocliv_bin or tools["ocliv"]
    ocliv_info: dict[str, Any] = {
        "installed": bool(ocliv_bin_eff),
        "isolated_runtime": bool(iso_ocliv_bin and iso_ocliv_bin != tools["ocliv"]),
        "binary": ocliv_bin_eff,
        "version": None,
        "relay": None,
        "device": None,
        "key_id": None,
        "online": False,
        "observed_edge_mode": "unknown",  # "wildcard" | "single-host" | "unknown"
        "existing_services": [],
    }
    if ocliv_bin_eff:
        try:
            vr = subprocess.run([ocliv_bin_eff, "version"], capture_output=True, text=True, timeout=5, env=iso_ocliv_env)
            if vr.returncode == 0:
                ocliv_info["version"] = (vr.stdout or "").strip()
        except Exception:
            pass
        try:
            r = subprocess.run([ocliv_bin_eff, "status"], capture_output=True, text=True, timeout=10, env=iso_ocliv_env)
            out = (r.stdout or "") + "\n" + (r.stderr or "")
            in_services = False
            saw_path_prefixed = False
            saw_origin_only = False
            for line in out.splitlines():
                s = line.strip()
                if s.startswith("Relay:"):
                    ocliv_info["relay"] = s.split(":", 1)[1].strip()
                elif s.startswith("Device:"):
                    dev_raw = s.split(":", 1)[1].strip()
                    ocliv_info["device"] = dev_raw
                    km = re.search(r"\((key-[A-Za-z0-9_-]+)\)", dev_raw)
                    if km:
                        ocliv_info["key_id"] = km.group(1)
                elif "TUNNEL_ONLINE" in s or "SERVING" in s or "ACTIVE" in s:
                    ocliv_info["online"] = True
                if s == "Services:":
                    in_services = True
                    continue
                if in_services and s:
                    parts = s.split()
                    if len(parts) >= 4:
                        svc_url = parts[3]
                        ocliv_info["existing_services"].append(
                            {"name": parts[0], "type": parts[1], "state": parts[2], "url": svc_url}
                        )
                        if svc_url.startswith("https://"):
                            sp = urlsplit(svc_url)
                            if sp.path.startswith("/r/"):
                                saw_path_prefixed = True
                            elif sp.path in ("", "/", "/mcp"):
                                saw_origin_only = True
            if saw_path_prefixed and not saw_origin_only:
                ocliv_info["observed_edge_mode"] = "single-host"
            elif saw_origin_only and not saw_path_prefixed:
                ocliv_info["observed_edge_mode"] = "wildcard"
        except Exception:
            pass
        if not ocliv_info["relay"] or not ocliv_info["key_id"]:
            # When an isolated Ocliv runtime is freshly enrolled with 0 hosted services yet,
            # `ocliv status` prints "no active tunnel". Read enrolled relay_url + Ed25519 key_id
            # directly from config.toml + agent.key (never when only a pending/unenrolled key exists).
            cfg_relay = _read_relay_url_from_ocliv_config(_iso_cfg_dir)
            key_p = _iso_cfg_dir / "agent.key"
            if cfg_relay and key_p.is_file() and not key_p.is_symlink():
                if not ocliv_info["relay"]:
                    ocliv_info["relay"] = cfg_relay
                if not ocliv_info["key_id"]:
                    try:
                        import base64 as _b64
                        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
                        from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

                        raw_seed = _b64.b64decode(key_p.read_text(encoding="utf-8").strip())
                        pub_bytes = Ed25519PrivateKey.from_private_bytes(raw_seed[:32]).public_key().public_bytes(
                            Encoding.Raw, PublicFormat.Raw
                        )
                        ocliv_info["key_id"] = "key-" + hashlib.sha256(pub_bytes).hexdigest()[:16]
                    except Exception:
                        pass

    cf_dir = Path.home() / ".cloudflared"
    cf_logged_in = (cf_dir / "cert.pem").is_file()
    tunnels: list[dict[str, str]] = []
    if tools["cloudflared"] and cf_logged_in:
        try:
            r = subprocess.run(
                [tools["cloudflared"], "tunnel", "list", "--output", "json"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            if r.returncode == 0 and r.stdout.strip():
                raw = json.loads(r.stdout)
                if isinstance(raw, list):
                    for t in raw:
                        if isinstance(t, dict) and t.get("id") and t.get("name"):
                            tunnels.append({"id": str(t["id"]), "name": str(t["name"])})
        except Exception:
            pass
    env = read_service_env(root)
    return {
        "tools": {k: bool(v) for k, v in tools.items()},
        "ocliv": ocliv_info,
        "cloudflared_logged_in": cf_logged_in,
        "cloudflared_tunnels": tunnels,
        "current_hosts": {
            "callbacks": env.get("STRATOSPHERE_INGRESS_HOST", ""),
            "dot-personal": env.get("STRATOSPHERE_DOT_PERSONAL_HOST", ""),
            "dot-business-1": env.get("STRATOSPHERE_DOT_BUSINESS_1_HOST", ""),
            "dot-business-2": env.get("STRATOSPHERE_DOT_BUSINESS_2_HOST", ""),
        },
    }


def stratosphere_ocliv_runtime_paths(state_root: Optional[Path] = None) -> dict[str, Path]:
    """Return isolated Stratosphere Ocliv runtime paths (Option 1 — never touches shared ~/.local/share/ocliv or ~/.config/ocliv)."""
    root = state_root or state_root_dir()
    return {
        "runtime_dir": root / "ocliv-runtime" / "bin",
        "binary": root / "ocliv-runtime" / "bin" / "ocliv",
        "config_dir": root / "ocliv-config",
        "manifest": root / "ocliv-runtime" / "release-manifest.json",
    }


def stratosphere_ocliv_command_context(state_root: Optional[Path] = None) -> tuple[Optional[str], Optional[dict[str, str]], Path, str]:
    """Return (ocliv_bin, env, ocliv_cfg_dir, unit_prefix) preferring Stratosphere's isolated signed Ocliv runtime when installed."""
    root = state_root or state_root_dir()
    paths = stratosphere_ocliv_runtime_paths(root)
    if paths["binary"].is_file() and os.access(str(paths["binary"]), os.X_OK):
        env = dict(os.environ)
        paths["config_dir"].mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(paths["config_dir"], 0o700)
        env["OCLIV_CONFIG_DIR"] = str(paths["config_dir"])
        env["OCLIV_RUNTIME_DIR"] = str(paths["runtime_dir"])
        env["OCLIV_UNIT_PREFIX"] = "stratosphere-ocliv"
        env["OCLIV_PROFILE"] = "default"
        return str(paths["binary"]), env, paths["config_dir"], "stratosphere-ocliv"
    return shutil.which("ocliv"), None, Path.home() / ".config" / "ocliv", "ocliv"


def _read_relay_url_from_ocliv_config(cfg_dir: Path) -> Optional[str]:
    """Read relay_url from an Ocliv config directory (config.toml or config.json) safely without modifying it."""
    toml_p = cfg_dir / "config.toml"
    if toml_p.is_file() and not toml_p.is_symlink():
        try:
            data = tomllib.loads(toml_p.read_text(encoding="utf-8"))
            u = str(data.get("relay_url") or "").strip().rstrip("/")
            if u.startswith("https://"):
                return u
        except Exception:
            pass
    json_p = cfg_dir / "config.json"
    if json_p.is_file() and not json_p.is_symlink():
        try:
            data = json.loads(json_p.read_text(encoding="utf-8"))
            u = str(data.get("relay_url") or "").strip().rstrip("/")
            if u.startswith("https://"):
                return u
        except Exception:
            pass
    return None


def detect_ocliv_relay_url(
    state_root: Optional[Path] = None,
    *,
    shared_ocliv_cfg_dir: Optional[Path] = None,
) -> Optional[str]:
    """Auto-detect the existing Ocliv relay URL from env, isolated runtime, or shared Ocliv config (read-only)."""
    env_url = os.environ.get("STRATOSPHERE_OCLIV_RELAY_URL", "").strip().rstrip("/")
    if env_url.startswith("https://"):
        return env_url
    root = state_root or state_root_dir()
    iso_cfg = stratosphere_ocliv_runtime_paths(root)["config_dir"]
    u = _read_relay_url_from_ocliv_config(iso_cfg)
    if u:
        return u
    shared_cfg = shared_ocliv_cfg_dir or (Path.home() / ".config" / "ocliv")
    return _read_relay_url_from_ocliv_config(shared_cfg)


def detect_ocliv_relay_ssh(
    relay_url: Optional[str] = None,
    *,
    state_root: Optional[Path] = None,
    ssh_config_path: Optional[Path] = None,
    probe_connectivity: bool = False,
) -> Optional[str]:
    """Detect an existing authorized SSH target for the Ocliv relay host (read-only).

    Supports explicitly configured relay addresses (STRATOSPHERE_OCLIV_RELAY_SSH in env or service.env,
    e.g. 'user@192.0.2.170') as well as matching Host/HostName entries in ~/.ssh/config.
    Never modifies SSH config or attempts interactive password prompts.
    """
    candidates: list[str] = []
    explicit_env = os.environ.get("STRATOSPHERE_OCLIV_RELAY_SSH", "").strip()
    if explicit_env and re.fullmatch(r"[A-Za-z0-9._:@-]+", explicit_env) and not explicit_env.startswith("-"):
        candidates.append(explicit_env)
    if state_root is not None:
        svc_ssh = read_service_env(state_root).get("STRATOSPHERE_OCLIV_RELAY_SSH", "").strip()
        if svc_ssh and re.fullmatch(r"[A-Za-z0-9._:@-]+", svc_ssh) and not svc_ssh.startswith("-"):
            candidates.append(svc_ssh)

    relay_host = (urlsplit(relay_url).hostname or "").lower() if relay_url else ""
    cfg_p = ssh_config_path or (Path.home() / ".ssh" / "config")
    if cfg_p.is_file() and not cfg_p.is_symlink():
        try:
            cur_hosts: list[str] = []
            cur_hostname = ""
            for raw_ln in cfg_p.read_text(encoding="utf-8", errors="replace").splitlines():
                ln = raw_ln.strip()
                if not ln or ln.startswith("#"):
                    continue
                low = ln.lower()
                if low.startswith("host "):
                    cur_hosts = [h for h in ln.split()[1:] if "*" not in h and "?" not in h and not h.startswith("-")]
                    cur_hostname = ""
                elif low.startswith("hostname "):
                    cur_hostname = ln.split(None, 1)[1].strip().lower()
                    if relay_host and cur_hostname == relay_host:
                        candidates.extend(cur_hosts)
                    elif any(h.lower() in ("ocliv-relay", "ocliv-pi", "pi-relay") for h in cur_hosts):
                        candidates.extend(cur_hosts)
        except Exception:
            pass

    seen: set[str] = set()
    ordered = [c for c in candidates if not (c in seen or seen.add(c))]
    if not ordered:
        return None
    if not probe_connectivity:
        return ordered[0]
    ssh_bin = shutil.which("ssh")
    if not ssh_bin:
        return None
    for cand in ordered:
        try:
            r = subprocess.run(
                [ssh_bin, "-o", "BatchMode=yes", "-o", "ConnectTimeout=3", cand, "true"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if r.returncode == 0:
                return cand
        except Exception:
            continue
    return None


def discover_ocliv_relay_admin_context(
    ssh_target: Optional[str] = None,
    *,
    relay_data_dir: Optional[str] = None,
    relay_bin: Optional[str] = None,
    relay_user: Optional[str] = None,
) -> dict[str, Any]:
    """Resolve the running Ocliv relay's data directory, executable, and service account.

    Avoids Ocliv's relative `./ocliv-relay-data` default by discovering the installed relay's
    configuration over read-only SSH when available, or falling back to standard production defaults
    (`/var/lib/ocliv`, `/usr/local/bin/ocliv`, user `ocliv`).
    """
    data_dir = (relay_data_dir or os.environ.get("STRATOSPHERE_OCLIV_RELAY_DATA_DIR", "")).strip()
    bin_path = (relay_bin or os.environ.get("STRATOSPHERE_OCLIV_RELAY_BIN", "")).strip()
    svc_user = (relay_user or os.environ.get("STRATOSPHERE_OCLIV_RELAY_USER", "")).strip()
    discovered_via_ssh = False

    if ssh_target and (not data_dir or not bin_path or not svc_user):
        ssh_bin = shutil.which("ssh")
        if ssh_bin:
            probe_script = (
                "if [ -r /etc/ocliv/relay.env ]; then grep -E '^(OCLIV_DATA_DIR|DATA_DIR)=' /etc/ocliv/relay.env || true; fi; "
                "systemctl show -p User -p ExecStart ocliv-relay.service 2>/dev/null || true; "
                "command -v ocliv 2>/dev/null || true"
            )
            try:
                sr = subprocess.run(
                    [ssh_bin, "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", ssh_target, probe_script],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                if sr.returncode == 0:
                    discovered_via_ssh = True
                    out = sr.stdout or ""
                    if not data_dir:
                        m_env = re.search(r"^(?:OCLIV_DATA_DIR|DATA_DIR)=['\"]?([^'\"\s]+)", out, re.MULTILINE)
                        if m_env:
                            data_dir = m_env.group(1).strip()
                        else:
                            m_flag = re.search(r"--data(?:=|\s+)([^\s;'\"]+)", out)
                            if m_flag:
                                data_dir = m_flag.group(1).strip()
                    if not svc_user:
                        m_u = re.search(r"^User=([A-Za-z0-9._-]+)$", out, re.MULTILINE)
                        if m_u:
                            svc_user = m_u.group(1).strip()
                    if not bin_path:
                        m_ex = re.search(r"path=([^\s;]+/ocliv)\b", out)
                        if m_ex:
                            bin_path = m_ex.group(1).strip()
                        else:
                            for ln in out.splitlines():
                                s = ln.strip()
                                if s.startswith("/") and s.endswith("/ocliv"):
                                    bin_path = s
                                    break
            except Exception:
                pass

    return {
        "data_dir": data_dir or "/var/lib/ocliv",
        "relay_bin": bin_path or "/usr/local/bin/ocliv",
        "relay_user": svc_user or "ocliv",
        "discovered_via_ssh": discovered_via_ssh,
    }


def build_ocliv_relay_admin_commands(
    pairing_code: str,
    *,
    tenant: str = "default",
    data_dir: str = "/var/lib/ocliv",
    relay_bin: str = "/usr/local/bin/ocliv",
    relay_user: str = "ocliv",
) -> dict[str, str]:
    """Construct exact, data-dir-qualified Ocliv relay pending & approve commands."""
    if not re.fullmatch(r"[A-Za-z0-9._/-]+", data_dir) or data_dir.startswith("-"):
        raise ValueError(f"Invalid relay data_dir: {data_dir!r}")
    if not re.fullmatch(r"[A-Za-z0-9._/-]+", relay_bin) or relay_bin.startswith("-"):
        raise ValueError(f"Invalid relay binary path: {relay_bin!r}")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", relay_user) or relay_user.startswith("-"):
        raise ValueError(f"Invalid relay service user: {relay_user!r}")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", tenant) or tenant.startswith("-"):
        raise ValueError(f"Invalid relay tenant: {tenant!r}")
    code_disp = pairing_code if (pairing_code and re.fullmatch(r"[A-Za-z0-9-]+", pairing_code)) else "<CODE>"
    prefix = f"sudo -u {relay_user} {relay_bin}"
    return {
        "pending_command": f"{prefix} relay pending --data {data_dir}",
        "approve_command": f"{prefix} relay approve {code_disp} --tenant {tenant} --data {data_dir}",
    }


def _pairing_ui_state_path(state_root: Path) -> Path:
    return state_root / "ocliv_pairing_ui.json"


def read_pending_ocliv_pairing(
    state_root: Optional[Path] = None,
    *,
    include_expired: bool = False,
) -> Optional[dict[str, Any]]:
    """Return pending Ocliv pairing metadata for the isolated runtime, distinguishing expired requests."""
    root = state_root or state_root_dir()
    _bin, _env, ocliv_cfg_dir, _prefix = stratosphere_ocliv_command_context(root)
    pending_p = ocliv_cfg_dir / "pair-pending.json"
    if not pending_p.is_file() or pending_p.is_symlink():
        return None
    expired = False
    try:
        st = json.loads(pending_p.read_text(encoding="utf-8"))
        exp_raw = str(st.get("expires_at") or "").strip()
        if exp_raw:
            exp_dt = datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
            if datetime.now(timezone.utc) >= exp_dt:
                expired = True
    except Exception:
        return None
    if expired and not include_expired:
        return None
    ui_meta: dict[str, Any] = {}
    ui_p = _pairing_ui_state_path(root)
    if ui_p.is_file() and not ui_p.is_symlink():
        try:
            loaded = json.loads(ui_p.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and loaded.get("key_id") == st.get("key_id"):
                ui_meta = loaded
        except Exception:
            pass
    return {
        "relay_url": str(st.get("relay_url") or ""),
        "key_id": str(st.get("key_id") or ""),
        "expires_at": str(st.get("expires_at") or ""),
        "pairing_code": str(ui_meta.get("pairing_code") or ""),
        "expired": expired,
    }


def ensure_isolated_ocliv_enrolled(
    state_root: Optional[Path] = None,
    *,
    relay_url: Optional[str] = None,
    relay_ssh: Optional[str] = None,
    relay_data_dir: Optional[str] = None,
    relay_bin: Optional[str] = None,
    relay_user: Optional[str] = None,
    approve_ssh_callback: Optional[Callable[[str, str, str], bool]] = None,
    wait: bool = True,
    timeout_seconds: int = 300,
    tenant: str = "default",
    shared_ocliv_cfg_dir: Optional[Path] = None,
) -> dict[str, Any]:
    """Enroll Stratosphere's isolated Ocliv runtime using Ocliv's native `ocliv pair` / `pair resume` flow.

    - Never requires the operator to manually mint, copy, or transfer secret enrollment credentials.
    - Never touches the shared ~/.config/ocliv identity, shared ~/.local/bin/ocliv binary, or relay config.
    - Reuses any unexpired `pair-pending.json` (and existing `agent.key` if a prior request expired).
    - Always qualifies relay admin commands with the relay's data directory (`--data /var/lib/ocliv` or
      discovered `/etc/ocliv/relay.env` `OCLIV_DATA_DIR`), executable, and service user.
    - When authorized SSH is available AND `approve_ssh_callback` approves, verifies the exact pending
      `pairing_code` and `key_id` via `relay pending --data ...` BEFORE running `relay approve --data ...`,
      distinguishing expired requests, wrong-database mismatches, and already-approved requests.
    """
    root = state_root or state_root_dir()
    ocliv_bin, ocliv_env, ocliv_cfg_dir, _unit_prefix = stratosphere_ocliv_command_context(root)
    if not ocliv_bin:
        return {"ok": False, "error_code": "ocliv_missing", "error": "Ocliv binary not found."}

    disc = discover_ingress_options(root)
    oc = disc.get("ocliv", {})
    if oc.get("key_id") and oc.get("relay"):
        return {
            "ok": True,
            "already_enrolled": True,
            "key_id": oc["key_id"],
            "relay": oc["relay"],
            "isolated_runtime": bool(oc.get("isolated_runtime")),
        }

    if not re.fullmatch(r"[A-Za-z0-9._-]+", tenant) or tenant.startswith("-"):
        return {"ok": False, "error_code": "invalid_tenant", "error": f"Invalid Ocliv tenant name: {tenant!r}"}

    resolved_relay = (relay_url or "").strip().rstrip("/") or detect_ocliv_relay_url(
        root, shared_ocliv_cfg_dir=shared_ocliv_cfg_dir
    )
    if not resolved_relay or not resolved_relay.startswith("https://"):
        return {
            "ok": False,
            "error_code": "ocliv_relay_url_unknown",
            "error": "Could not auto-detect an Ocliv HTTPS relay URL (set STRATOSPHERE_OCLIV_RELAY_URL or enroll Ocliv).",
        }

    pending_any = read_pending_ocliv_pairing(root, include_expired=True)
    expired_prior_request = bool(pending_any and pending_any.get("expired"))
    pending = pending_any if (pending_any and not pending_any.get("expired")) else None
    pairing_code = ""
    key_id = ""
    if pending and pending.get("relay_url", "").rstrip("/") == resolved_relay:
        pairing_code = str(pending.get("pairing_code") or "")
        key_id = str(pending.get("key_id") or "")
    else:
        # Note: Ocliv's `cmdPair` automatically reuses existing `agent.key` in OCLIV_CONFIG_DIR
        # without generating a new identity when a prior pairing request has expired.
        pr = subprocess.run(
            [ocliv_bin, "pair", resolved_relay, "--no-wait"],
            capture_output=True,
            text=True,
            timeout=25,
            env=ocliv_env,
        )
        combined = f"{pr.stdout or ''}\n{pr.stderr or ''}"
        if pr.returncode != 0:
            return {
                "ok": False,
                "error_code": "ocliv_pair_request_failed",
                "error": f"ocliv pair failed (exit {pr.returncode}): {combined.strip()[:400]}",
                "relay_url": resolved_relay,
                "expired_prior_request": expired_prior_request,
            }
        m_code = re.search(r"Pairing code:\s*([A-Za-z0-9-]+)", combined)
        m_key = re.search(r"(key-[A-Za-z0-9]+)", combined)
        if m_code:
            pairing_code = m_code.group(1).strip()
        if m_key:
            key_id = m_key.group(1).strip()
        ui_p = _pairing_ui_state_path(root)
        try:
            ui_p.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            ui_payload = json.dumps(
                {
                    "relay_url": resolved_relay,
                    "pairing_code": pairing_code,
                    "key_id": key_id,
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                },
                indent=2,
            )
            tmp = ui_p.with_suffix(".json.tmp")
            fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
            try:
                os.write(fd, ui_payload.encode("utf-8"))
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, ui_p)
        except Exception:
            pass

    ssh_target = relay_ssh or detect_ocliv_relay_ssh(resolved_relay, state_root=root, probe_connectivity=False)
    admin_ctx = discover_ocliv_relay_admin_context(
        ssh_target,
        relay_data_dir=relay_data_dir,
        relay_bin=relay_bin,
        relay_user=relay_user,
    )
    try:
        cmds = build_ocliv_relay_admin_commands(
            pairing_code,
            tenant=tenant,
            data_dir=admin_ctx["data_dir"],
            relay_bin=admin_ctx["relay_bin"],
            relay_user=admin_ctx["relay_user"],
        )
    except ValueError as exc:
        return {"ok": False, "error_code": "invalid_relay_admin_config", "error": str(exc)}
    pending_cmd = cmds["pending_command"]
    approve_cmd = cmds["approve_command"]

    # Automated SSH approval path (ONLY when authorized SSH is available AND operator explicitly approves)
    ssh_approved = False
    if (
        ssh_target
        and pairing_code
        and re.fullmatch(r"[A-Za-z0-9-]+", pairing_code)
        and approve_ssh_callback is not None
        and approve_ssh_callback(ssh_target, pairing_code, approve_cmd)
    ):
        ssh_bin = shutil.which("ssh")
        if ssh_bin:
            # Verify the pending pairing code and expected publisher key exist in the target DB BEFORE approving
            pr_chk = subprocess.run(
                [ssh_bin, "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", ssh_target, pending_cmd],
                capture_output=True,
                text=True,
                timeout=20,
            )
            chk_out = f"{pr_chk.stdout or ''}\n{pr_chk.stderr or ''}"
            code_found = pairing_code in chk_out
            key_found = (not key_id) or (key_id in chk_out) or (key_id.removeprefix("key-") in chk_out)
            if pr_chk.returncode != 0 or not (code_found and key_found):
                # Distinguish already-approved from wrong-database / expired before failing
                quick_res = subprocess.run(
                    [ocliv_bin, "pair", "resume", "--timeout", "3s"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    env=ocliv_env,
                )
                if quick_res.returncode == 0:
                    try:
                        _pairing_ui_state_path(root).unlink(missing_ok=True)
                    except Exception:
                        pass
                    disc_now = discover_ingress_options(root)
                    oc_now = disc_now.get("ocliv", {})
                    if oc_now.get("key_id"):
                        return {
                            "ok": True,
                            "enrolled": True,
                            "already_approved": True,
                            "ssh_approved": False,
                            "key_id": oc_now["key_id"],
                            "relay": oc_now.get("relay") or resolved_relay,
                            "isolated_runtime": bool(oc_now.get("isolated_runtime")),
                        }
                return {
                    "ok": False,
                    "status": "awaiting_relay_approval",
                    "error_code": "ocliv_relay_data_dir_mismatch",
                    "error": (
                        f"Pending pairing code {pairing_code} (key {key_id or 'unknown'}) was not found in "
                        f"relay database {admin_ctx['data_dir']} via `{pending_cmd}`. "
                        "Verify the running relay's `--data` directory (STRATOSPHERE_OCLIV_RELAY_DATA_DIR)."
                    ),
                    "resumable": True,
                    "relay_url": resolved_relay,
                    "key_id": key_id,
                    "pairing_code": pairing_code,
                    "pending_command": pending_cmd,
                    "approve_command": approve_cmd,
                    "relay_data_dir": admin_ctx["data_dir"],
                    "relay_bin": admin_ctx["relay_bin"],
                    "relay_user": admin_ctx["relay_user"],
                }

            sr = subprocess.run(
                [ssh_bin, "-o", "BatchMode=yes", "-o", "ConnectTimeout=8", ssh_target, approve_cmd],
                capture_output=True,
                text=True,
                timeout=20,
            )
            if sr.returncode == 0:
                ssh_approved = True

    if not wait and not ssh_approved:
        return {
            "ok": False,
            "status": "awaiting_relay_approval",
            "resumable": True,
            "expired_prior_request": expired_prior_request,
            "relay_url": resolved_relay,
            "key_id": key_id,
            "pairing_code": pairing_code,
            "pending_command": pending_cmd,
            "approve_command": approve_cmd,
            "relay_data_dir": admin_ctx["data_dir"],
            "relay_bin": admin_ctx["relay_bin"],
            "relay_user": admin_ctx["relay_user"],
            "ssh_target": ssh_target,
        }

    # Poll for approval completion via Ocliv's native `ocliv pair resume`
    eff_timeout = max(10, int(timeout_seconds))
    rr = subprocess.run(
        [ocliv_bin, "pair", "resume", "--timeout", f"{eff_timeout}s"],
        capture_output=True,
        text=True,
        timeout=eff_timeout + 15,
        env=ocliv_env,
    )
    if rr.returncode != 0:
        err_txt = (rr.stderr or rr.stdout or "").strip()[:400]
        is_exp = "expired" in err_txt.lower()
        return {
            "ok": False,
            "status": "pairing_expired" if is_exp else "awaiting_relay_approval",
            "error_code": "ocliv_pair_expired" if is_exp else "ocliv_pair_resume_incomplete",
            "error": err_txt or f"ocliv pair resume exited with status {rr.returncode}",
            "resumable": True,
            "relay_url": resolved_relay,
            "key_id": key_id,
            "pairing_code": pairing_code,
            "pending_command": pending_cmd,
            "approve_command": approve_cmd,
            "relay_data_dir": admin_ctx["data_dir"],
            "relay_bin": admin_ctx["relay_bin"],
            "relay_user": admin_ctx["relay_user"],
        }

    # Clean up non-secret UI display cache and verify enrollment authoritatively
    try:
        _pairing_ui_state_path(root).unlink(missing_ok=True)
    except Exception:
        pass
    disc_after = discover_ingress_options(root)
    oc_after = disc_after.get("ocliv", {})
    if not oc_after.get("key_id"):
        return {
            "ok": False,
            "error_code": "ocliv_enrollment_unverified",
            "error": "ocliv pair resume exited 0 but isolated publisher key_id is not reported by `ocliv status`.",
            "relay_url": resolved_relay,
        }
    return {
        "ok": True,
        "enrolled": True,
        "ssh_approved": ssh_approved,
        "key_id": oc_after["key_id"],
        "relay": oc_after.get("relay") or resolved_relay,
        "isolated_runtime": bool(oc_after.get("isolated_runtime")),
    }


def _inspect_ocliv_service(
    ocliv_bin: str,
    svc_name: str,
    *,
    env: Optional[dict[str, str]] = None,
) -> tuple[str, Any]:
    """Query `ocliv status <name> --json` and classify the outcome strictly (UX-R4-002).

    Returns one of:
      ("found", dict)
      ("not_found", error_str)
      ("query_failed", error_str)
      ("malformed", error_str)
    Never treats query failures or malformed JSON as confirmed absence.
    """
    try:
        st = subprocess.run([ocliv_bin, "status", svc_name, "--json"], capture_output=True, text=True, timeout=15, env=env)
    except subprocess.TimeoutExpired:
        return "query_failed", f"ocliv status timed out for '{svc_name}'"
    except Exception as exc:
        return "query_failed", f"ocliv status failed for '{svc_name}': {exc}"

    combined = f"{st.stdout or ''}\n{st.stderr or ''}".strip()
    if st.returncode != 0:
        low = combined.lower()
        if f'unknown service "{svc_name.lower()}"' in low or "service not found" in low:
            return "not_found", combined
        # Ocliv returns nonzero exit codes (e.g. 3/8) with a valid JSON status payload for OFFLINE/DEGRADED services
        if (st.stdout or "").strip().startswith("{"):
            try:
                degraded = json.loads(st.stdout)
                if isinstance(degraded, dict) and degraded.get("name") == svc_name and degraded.get("service_id"):
                    return "found", degraded
            except Exception:
                pass
        return "query_failed", combined or f"ocliv status exited with code {st.returncode}"

    if not (st.stdout or "").strip():
        return "malformed", f"ocliv status returned empty stdout for '{svc_name}'"
    try:
        data = json.loads(st.stdout)
    except Exception as exc:
        return "malformed", f"ocliv status returned invalid JSON for '{svc_name}': {exc}"
    if not isinstance(data, dict):
        return "malformed", f"ocliv status returned non-object JSON for '{svc_name}'"
    return "found", data


def _lookup_ocliv_service_record(svc_name: str, ocliv_cfg_dir: Optional[Path] = None) -> Optional[dict[str, Any]]:
    """Read Ocliv's authoritative local services.json record for svc_name (read-only)."""
    cfg_dir = ocliv_cfg_dir or (Path.home() / ".config" / "ocliv")
    svc_file = cfg_dir / "services.json"
    if not svc_file.is_file() or svc_file.is_symlink():
        return None
    try:
        data = json.loads(svc_file.read_text(encoding="utf-8"))
    except Exception:
        return None
    if isinstance(data, dict):
        if svc_name in data and isinstance(data[svc_name], dict):
            return data[svc_name]
        services = data.get("services")
        if isinstance(services, dict) and isinstance(services.get(svc_name), dict):
            return services[svc_name]
        if isinstance(services, list):
            for item in services:
                if isinstance(item, dict) and item.get("name") == svc_name:
                    return item
    return None


def _validate_ocliv_publication_metadata(
    info: dict[str, Any],
    *,
    svc_name: str,
    proxy_port: int,
    local_key_id: Optional[str],
    require_origin_only: bool,
    expected_protocol: str = "http",
    expected_auth_profile: Optional[str] = None,
    require_runtime_verified: bool = False,
    ocliv_cfg_dir: Optional[Path] = None,
) -> tuple[bool, str, str]:
    """Unified protocol-aware authoritative validation for HTTP and MCP Ocliv publications (STS-R15-006).

    Requires actual evidence for publication_id, authenticated device identity, protocol,
    auth_profile (when specified), destination loopback address/port, state, health,
    runtime generation verification, reconciliation state, and HTTPS public_url matching publication_id.
    """
    pub_id = str(info.get("publication_id") or "").strip()
    if not pub_id:
        return False, "ocliv_missing_publication_id", f"Ocliv service '{svc_name}' did not report a publication_id."
    svc_type = str(info.get("type") or "").strip().lower()
    if svc_type != expected_protocol.lower():
        return False, "ocliv_service_protocol_mismatch", f"Ocliv service '{svc_name}' uses protocol '{svc_type or 'missing'}', expected '{expected_protocol}'."
    if expected_auth_profile is not None:
        auth_prof = str(info.get("auth_profile") or "").strip()
        if auth_prof != expected_auth_profile:
            return False, "ocliv_auth_profile_mismatch", f"Ocliv service '{svc_name}' has auth_profile='{auth_prof or 'missing'}', expected '{expected_auth_profile}'."
    state_str = str(info.get("state") or "").strip().upper()
    health_str = str(info.get("health") or "").strip().upper()
    if state_str not in ("SERVING", "ACTIVE"):
        return False, "ocliv_service_not_serving", f"Ocliv service '{svc_name}' state is '{state_str or 'missing'}', expected SERVING/ACTIVE."
    if health_str not in ("READY", "OK"):
        return False, "ocliv_service_unhealthy", f"Ocliv service '{svc_name}' health is '{health_str or 'missing'}', expected READY/OK."

    # STS-R15-006: Validate runtime configuration generation & reconciliation state when present / required
    if "current_runtime_verified" in info or require_runtime_verified:
        crv = info.get("current_runtime_verified")
        want_gen = info.get("desired_config_generation")
        obs_gen = info.get("observed_config_generation")
        if crv is not True:
            return (
                False,
                "ocliv_runtime_generation_unverified",
                f"Ocliv service '{svc_name}' runtime configuration generation {want_gen or 1} is unverified (observed={obs_gen or 0}).",
            )
        if want_gen is not None and obs_gen is not None:
            try:
                if int(obs_gen) <= 0 or int(obs_gen) != int(want_gen):
                    return (
                        False,
                        "ocliv_runtime_generation_mismatch",
                        f"Ocliv service '{svc_name}' observed generation {obs_gen} != desired generation {want_gen}.",
                    )
            except (TypeError, ValueError):
                return False, "ocliv_runtime_generation_invalid", f"Ocliv service '{svc_name}' reported invalid config generation."
    reconcile = info.get("reconcile")
    if isinstance(reconcile, dict):
        rphase = str(reconcile.get("phase") or "").strip().upper()
        if rphase and rphase not in ("VERIFIED", "IDLE", "COMPLETED", "NONE"):
            return (
                False,
                "ocliv_reconciliation_unresolved",
                f"Ocliv service '{svc_name}' has unresolved reconciliation phase '{rphase}' ({reconcile.get('last_error_code') or ''}).",
            )
    if "attachment_verified" in info and info.get("attachment_verified") is False:
        return False, "ocliv_attachment_unverified", f"Ocliv service '{svc_name}' relay attachment is not verified."
    if "relay_state" in info:
        rstate = str(info.get("relay_state") or "").strip().upper()
        if rstate and rstate not in ("VERIFIED", "ACTIVE", "REGISTERED", "ONLINE"):
            return False, "ocliv_relay_state_unhealthy", f"Ocliv service '{svc_name}' relay_state is '{rstate}'."

    # Require BOTH local device key AND publication authenticated_key_id to be known and match!
    if not local_key_id or not str(local_key_id).strip():
        return False, "ocliv_missing_local_key_id", "Could not establish local Ocliv device key_id for ownership verification."
    auth_key = str(info.get("authenticated_key_id") or "").strip()
    if not auth_key or auth_key != str(local_key_id).strip():
        return False, "ocliv_service_key_mismatch", f"Ocliv service '{svc_name}' key '{auth_key or 'missing'}' does not match local device '{local_key_id}'."

    # Require explicit destination port AND loopback address evidence!
    dest_host = str(info.get("local_host") or info.get("target_host") or "").strip().lower()
    svc_port = info.get("port")
    target_url = str(info.get("local_url") or info.get("local_target") or info.get("backend_url") or info.get("target") or "").strip()
    if not target_url and svc_port is None:
        # Ocliv 1019 `status --json` omits `port`/`local_url` for MCP services; read authoritative services.json record.
        svc_rec = _lookup_ocliv_service_record(svc_name, ocliv_cfg_dir=ocliv_cfg_dir)
        if isinstance(svc_rec, dict) and svc_rec.get("local_url"):
            target_url = str(svc_rec["local_url"]).strip()
    if target_url:
        tp = urlsplit(target_url if "://" in target_url else f"http://{target_url}")
        if tp.hostname and not dest_host:
            dest_host = tp.hostname.lower()
        if tp.port is not None and svc_port is None:
            svc_port = tp.port
    if svc_port is None:
        return False, "ocliv_missing_destination_port", f"Ocliv service '{svc_name}' did not report its local target port (expected {proxy_port})."
    try:
        if int(svc_port) != int(proxy_port):
            return False, "ocliv_service_port_mismatch", f"Ocliv service '{svc_name}' targets port {svc_port}, expected {proxy_port}."
    except (TypeError, ValueError):
        return False, "ocliv_service_port_invalid", f"Ocliv service '{svc_name}' reported invalid port '{svc_port}'."
    if dest_host and dest_host not in ("127.0.0.1", "localhost", "::1"):
        return False, "ocliv_destination_not_loopback", f"Ocliv service '{svc_name}' targets non-loopback host '{dest_host}'."

    pub_url = str(info.get("public_url") or "").strip()
    if not pub_url.startswith("https://"):
        return False, "ocliv_url_invalid", f"Ocliv service '{svc_name}' returned non-HTTPS URL '{pub_url}'."
    parsed = urlsplit(pub_url)
    if not parsed.hostname:
        return False, "ocliv_hostname_missing", f"Ocliv URL '{pub_url}' has no hostname."
    if require_origin_only and parsed.path not in ("", "/"):
        return (
            False,
            "ocliv_single_host_path_prefix",
            f"Ocliv assigned path-prefixed URL '{pub_url}' for '{svc_name}'; this provider requires an origin-only HTTPS URL.",
        )
    # STS-R15-006: When URL uses /r/<id>..., require exact match with reported publication_id.
    norm_path = parsed.path.rstrip("/")
    m_pub = re.match(r"^/r/([A-Za-z0-9_-]{3,80})(?:/.*)?$", norm_path)
    if m_pub and m_pub.group(1) != pub_id:
        return (
            False,
            "ocliv_public_url_publication_id_mismatch",
            f"Ocliv public_url path '{norm_path}' does not match reported publication_id '{pub_id}'.",
        )
    if expected_protocol.lower() == "mcp" and expected_auth_profile == "upstream-oauth":
        pub_base = pub_url.rstrip("/")
        if pub_base.endswith("/mcp"):
            pub_base = pub_base[:-4]
        base_path = urlsplit(pub_base).path.rstrip("/")
        if not re.fullmatch(r"/r/[A-Za-z0-9_-]{3,80}", base_path):
            return False, "ocliv_publication_path_invalid", f"Unexpected Ocliv publication base URL '{pub_base}'."
    return True, "ok", ""


def _record_ocliv_reconciliation(root: Path, entry: dict[str, Any]) -> None:
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    rec_path = root / "ocliv_reconciliation.json"
    existing: list[dict[str, Any]] = []
    if rec_path.is_file():
        try:
            raw = json.loads(rec_path.read_text(encoding="utf-8"))
            if isinstance(raw, list):
                existing = raw
        except Exception:
            existing = []
    existing.append(entry)
    rec_path.write_text(json.dumps(existing, indent=2), encoding="utf-8")
    os.chmod(rec_path, 0o600)


def _rollback_ocliv_publications(
    ocliv_bin: str,
    created_records: list[tuple[str, str]],
    *,
    state_root: Optional[Path] = None,
    env: Optional[dict[str, str]] = None,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Remove ONLY publications created during this attempt after re-verifying exact publication_id (UX-R5-002).

    If expected_pub_id is empty/unknown, NEVER remove automatically; record for operator reconciliation instead.
    """
    removed: list[str] = []
    unresolved: list[dict[str, Any]] = []
    root = state_root or state_root_dir()

    for svc_name, expected_pub_id in reversed(created_records):
        if not expected_pub_id or not expected_pub_id.strip():
            rec = {
                "service_name": svc_name,
                "reason": "unknown_publication_id_prohibits_auto_removal",
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            unresolved.append(rec)
            _record_ocliv_reconciliation(root, rec)
            continue
        kind, info = _inspect_ocliv_service(ocliv_bin, svc_name, env=env) if env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
        if kind != "found":
            continue
        actual_pub_id = str(info.get("publication_id") or "").strip()
        if actual_pub_id != expected_pub_id.strip():
            rec = {
                "service_name": svc_name,
                "expected_publication_id": expected_pub_id,
                "observed_publication_id": actual_pub_id,
                "reason": "publication_id_mismatch_during_rollback",
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            unresolved.append(rec)
            _record_ocliv_reconciliation(root, rec)
            continue
        try:
            rr = subprocess.run([ocliv_bin, "remove", svc_name, "--yes"], capture_output=True, text=True, timeout=20, env=env)
            if rr.returncode == 0:
                removed.append(svc_name)
            else:
                rec = {
                    "service_name": svc_name,
                    "expected_publication_id": expected_pub_id,
                    "reason": "ocliv_remove_failed_during_rollback",
                    "exit_code": rr.returncode,
                    "detail": (rr.stderr or rr.stdout or "").strip()[:300],
                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                }
                unresolved.append(rec)
                _record_ocliv_reconciliation(root, rec)
        except Exception as exc:
            rec = {
                "service_name": svc_name,
                "expected_publication_id": expected_pub_id,
                "reason": "ocliv_remove_exception_during_rollback",
                "detail": str(exc)[:300],
                "recorded_at": datetime.now(timezone.utc).isoformat(),
            }
            unresolved.append(rec)
            _record_ocliv_reconciliation(root, rec)
    return removed, unresolved


def _snapshot_local_ingress_files(root: Path) -> dict[Path, Optional[str]]:
    """Capture pre-mutation contents of local Stratosphere ingress config files for full rollback."""
    targets = [
        root / "service.env",
        root / "trusted_bridges.json",
        root / "ocliv_publications.json",
        root / "port_reservations.json",
    ]
    for inst in ALLOWED_DOTS_INSTANCES:
        targets.append(root / "dots-bridges" / inst / "bridge.toml")
    snap: dict[Path, Optional[str]] = {}
    for p in targets:
        snap[p] = p.read_text(encoding="utf-8") if p.is_file() else None
    return snap


def _restore_local_ingress_files(
    snap: dict[Path, Optional[str]],
    *,
    services_to_reload: Optional[list[str]] = None,
) -> dict[str, str]:
    """Restore ONLY files that changed compared to snapshot and reload ONLY affected services (UX-R5-002)."""
    for p, content in snap.items():
        current = p.read_text(encoding="utf-8") if p.is_file() else None
        if current == content:
            continue
        if content is None:
            p.unlink(missing_ok=True)
        else:
            p.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            p.write_text(content, encoding="utf-8")
            os.chmod(p, 0o600)
    if services_to_reload:
        return reload_systemd_services(services_to_reload)
    return {}


def verify_poke_public_callback(
    callback_base_url: str,
    *,
    account_id: Optional[str] = None,
    callback_token: Optional[str] = None,
    timeout: float = 8.0,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Actively verify Poke's public HTTPS callback reachability, auth enforcement, and private-route blocking (UX-R5-003)."""
    base = (callback_base_url or "").strip().rstrip("/")
    if not base.startswith("https://"):
        return {"verified": False, "error_code": "invalid_callback_base_url", "error": "Poke callback base URL must use HTTPS.", "checks": []}

    checks: list[dict[str, Any]] = []
    all_ok = True
    kwargs: dict[str, Any] = {"timeout": timeout, "follow_redirects": False, "trust_env": False}
    if transport is not None:
        kwargs["transport"] = transport

    probe_acct = account_id or "probe-unregistered-check"
    cb_url = f"{base}/v1/callbacks/poke/{probe_acct}/mcp"

    with httpx.Client(**kwargs) as client:
        # 1. Unauthenticated POST to Poke callback MUST reach Stratosphere and return 401 (or 404 for unknown probe account)
        try:
            r_unauth = client.post(cb_url, json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
            expected_codes = (401,) if account_id else (401, 404)
            ok1 = r_unauth.status_code in expected_codes
            checks.append({"label": "poke_unauth_rejected", "url": cb_url, "status": r_unauth.status_code, "ok": ok1})
            if not ok1:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "poke_unauth_rejected", "url": cb_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 2. If enrolled account + callback_token available, exercise authenticated JSON-RPC MCP
        #    ping, initialize, and tools/list — validating actual JSON-RPC 2.0 response bodies!
        if account_id and callback_token:
            auth_hdr = {"Authorization": f"Bearer {callback_token}"}
            mcp_probes = (
                ("poke_auth_mcp_ping", 2, {"jsonrpc": "2.0", "id": 2, "method": "ping"}),
                (
                    "poke_auth_mcp_initialize",
                    3,
                    {
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "initialize",
                        "params": {
                            "protocolVersion": "2024-11-05",
                            "capabilities": {},
                            "clientInfo": {"name": "stratosphere-probe", "version": "1.0"},
                        },
                    },
                ),
                ("poke_auth_mcp_tools_list", 4, {"jsonrpc": "2.0", "id": 4, "method": "tools/list"}),
            )
            for label, req_id, body in mcp_probes:
                try:
                    r_auth = client.post(cb_url, headers=auth_hdr, json=body)
                    detail = ""
                    ok_m = r_auth.status_code == 200
                    if ok_m:
                        try:
                            j = r_auth.json()
                        except Exception:
                            j = None
                            ok_m = False
                            detail = "invalid_json"
                        if ok_m:
                            if not isinstance(j, dict) or j.get("jsonrpc") != "2.0" or j.get("id") != req_id or "error" in j or not isinstance(j.get("result"), dict):
                                ok_m = False
                                detail = "invalid_jsonrpc_envelope"
                            elif label == "poke_auth_mcp_initialize":
                                res_obj = j["result"]
                                if not res_obj.get("protocolVersion") or not isinstance(res_obj.get("serverInfo"), dict):
                                    ok_m = False
                                    detail = "invalid_initialize_result"
                            elif label == "poke_auth_mcp_tools_list":
                                if not isinstance(j["result"].get("tools"), list):
                                    ok_m = False
                                    detail = "invalid_tools_list_result"
                    entry: dict[str, Any] = {"label": label, "url": cb_url, "status": r_auth.status_code, "ok": ok_m}
                    if detail:
                        entry["detail"] = detail
                    checks.append(entry)
                    if not ok_m:
                        all_ok = False
                except Exception as exc:
                    checks.append({"label": label, "url": cb_url, "status": None, "ok": False, "error": str(exc)})
                    all_ok = False

        # 3. Private control API endpoints MUST return HTTP 403
        for priv_path, label in (
            ("/v1/accounts", "private_accounts_blocked"),
            ("/v1/operations/unresolved", "private_ops_blocked"),
        ):
            p_url = f"{base}{priv_path}"
            try:
                rp = client.get(p_url)
                okp = rp.status_code == 403
                checks.append({"label": label, "url": p_url, "status": rp.status_code, "ok": okp})
                if not okp:
                    all_ok = False
            except Exception as exc:
                checks.append({"label": label, "url": p_url, "status": None, "ok": False, "error": str(exc)})
                all_ok = False

    return {
        "verified": all_ok,
        "callback_base_url": base,
        "checks": checks,
        "error_code": None if all_ok else "poke_public_callback_verification_failed",
    }


def discover_tailscale_funnel() -> dict[str, Any]:
    """Read-only inspection of authorized Tailscale Funnel capabilities & per-port backends.

    Uses `tailscale funnel status --json` to inspect exact TCP/Web/Handlers/AllowFunnel state.
    Distinguishes confirmed unused ports from failed/incomplete status queries (`funnel_status_ok`).
    Strictly excludes port 443 from `available_spark_ports`.
    """
    ts_bin = shutil.which("tailscale")
    info: dict[str, Any] = {
        "installed": bool(ts_bin),
        "dns_name": None,
        "funnel_enabled": False,
        "funnel_status_ok": False,
        "funnel_status_error": None,
        "allowed_ports": [],
        "in_use_ports": [],
        "port_backends": {},
        "available_spark_ports": [],
    }
    if not ts_bin:
        return info
    try:
        st = subprocess.run([ts_bin, "status", "--json"], capture_output=True, text=True, timeout=8)
        if st.returncode != 0 or not st.stdout.strip():
            info["funnel_status_error"] = (st.stderr or st.stdout or "tailscale status failed").strip()
            return info
        data = json.loads(st.stdout)
        self_node = data.get("Self") or {}
        dns = str(self_node.get("DNSName") or "").strip().rstrip(".")
        if dns:
            info["dns_name"] = dns
        caps = self_node.get("Capabilities") or []
        if any(str(c).lower() == "funnel" for c in caps):
            info["funnel_enabled"] = True
        for c in caps:
            cs = str(c)
            if "funnel-ports?ports=" in cs:
                raw_ports = cs.split("ports=", 1)[1].split("&", 1)[0]
                for part in raw_ports.split(","):
                    if part.strip().isdigit():
                        info["allowed_ports"].append(int(part.strip()))
    except Exception as exc:
        info["funnel_status_error"] = str(exc)
        return info

    try:
        fs = subprocess.run([ts_bin, "funnel", "status", "--json"], capture_output=True, text=True, timeout=8)
        if fs.returncode != 0:
            info["funnel_status_error"] = (fs.stderr or fs.stdout or "tailscale funnel status --json failed").strip()
            return info
        raw_out = (fs.stdout or "").strip()
        fdoc = json.loads(raw_out) if raw_out else {}
        if not isinstance(fdoc, dict):
            info["funnel_status_error"] = "malformed tailscale funnel status JSON"
            return info
    except Exception as exc:
        info["funnel_status_error"] = str(exc)
        return info

    info["funnel_status_ok"] = True
    tcp_map = fdoc.get("TCP") or {}
    web_map = fdoc.get("Web") or {}
    allow_map = fdoc.get("AllowFunnel") or {}

    ports_seen: set[int] = set()
    for p_str in tcp_map.keys():
        if str(p_str).isdigit():
            ports_seen.add(int(p_str))
    for hp in list(web_map.keys()) + list(allow_map.keys()):
        if ":" in str(hp):
            p_part = str(hp).rsplit(":", 1)[1]
            if p_part.isdigit():
                ports_seen.add(int(p_part))

    dns_name = info["dns_name"] or ""
    for p in sorted(ports_seen):
        info["in_use_ports"].append(p)
        hp_key = f"{dns_name}:{p}" if dns_name else ""
        web_entry = web_map.get(hp_key) if hp_key else None
        if web_entry is None:
            for k, v in web_map.items():
                if str(k).endswith(f":{p}"):
                    web_entry = v
                    hp_key = str(k)
                    break
        handlers_raw = (web_entry or {}).get("Handlers") or {}
        handlers: dict[str, str] = {}
        for path_k, hval in handlers_raw.items():
            if isinstance(hval, dict) and isinstance(hval.get("Proxy"), str):
                handlers[str(path_k)] = hval["Proxy"].strip().rstrip("/")
            else:
                handlers[str(path_k)] = json.dumps(hval, sort_keys=True)
        tcp_entry = tcp_map.get(str(p)) or {}
        info["port_backends"][p] = {
            "https": bool(tcp_entry.get("HTTPS")),
            "funnel_on": bool(allow_map.get(hp_key, False)),
            "handlers": handlers,
        }

    info["available_spark_ports"] = [
        p for p in info["allowed_ports"] if p != 443 and p not in info["in_use_ports"]
    ]
    return info


def _funnel_listener_owned_by_stratosphere(port_backend: Optional[dict[str, Any]], proxy_port: int) -> bool:
    """Verify actual Tailscale Funnel backend points strictly to Stratosphere's restricted ingress proxy."""
    if not isinstance(port_backend, dict):
        return False
    expected_proxy = f"http://127.0.0.1:{int(proxy_port)}"
    handlers = port_backend.get("handlers") or {}
    return (
        port_backend.get("https") is True
        and port_backend.get("funnel_on") is True
        and handlers == {"/": expected_proxy}
    )


def _rollback_tailscale_funnel_port(ts_bin: str, port: int) -> bool:
    """Disable ONLY the exact non-443 Tailscale Funnel listener created by this attempt."""
    if int(port) == 443:
        return False
    try:
        rr = subprocess.run(
            [ts_bin, "funnel", f"--https={int(port)}", "off"],
            capture_output=True,
            text=True,
            timeout=20,
        )
        return rr.returncode == 0
    except Exception:
        return False


def configure_tailscale_funnel_spark(
    *,
    port: int = 8443,
    proxy_port: int = 8798,
    state_root: Optional[Path] = None,
    verify_public: bool = False,
    verify_transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Configure shared Gemini Spark origin-only HTTPS ingress on a dedicated non-443 Tailscale Funnel port.

    - Never touches port 443 or any unrelated listener.
    - Fails closed if `tailscale funnel status --json` fails (never assumes an unqueried port is unused).
    - Inspects actual Funnel backend destination & AllowFunnel state before reusing an occupied port.
    - Rolls back BOTH local files/services AND the newly created Funnel listener on any failure.
    """
    if int(port) == 443:
        return {
            "ok": False,
            "error_code": "port_443_prohibited",
            "error": "Refusing to modify Tailscale Funnel port 443 (reserved for unrelated services). Use port 8443 or 10000.",
        }
    root = state_root or state_root_dir()
    ts_bin = shutil.which("tailscale")
    if not ts_bin:
        return {"ok": False, "error_code": "tailscale_missing", "error": "tailscale CLI not found."}

    disc = discover_tailscale_funnel()
    dns_name = disc.get("dns_name")
    if not dns_name or not disc.get("funnel_enabled"):
        return {
            "ok": False,
            "error_code": "tailscale_funnel_unavailable",
            "error": "Tailscale Funnel is not enabled on this node.",
        }
    if not disc.get("funnel_status_ok"):
        return {
            "ok": False,
            "error_code": "tailscale_funnel_status_failed",
            "error": f"Could not inspect current Tailscale Funnel listeners: {disc.get('funnel_status_error') or 'unknown error'}",
        }
    if int(port) not in disc.get("allowed_ports", []):
        return {
            "ok": False,
            "error_code": "tailscale_funnel_port_not_allowed",
            "error": f"Tailscale Funnel port {port} is not in allowed_ports {disc.get('allowed_ports')}.",
        }

    expected_origin = f"https://{dns_name}:{int(port)}"
    port_in_use = int(port) in disc.get("in_use_ports", [])
    already_owned = port_in_use and _funnel_listener_owned_by_stratosphere(
        disc.get("port_backends", {}).get(int(port)), proxy_port
    )
    if port_in_use and not already_owned:
        return {
            "ok": False,
            "error_code": "tailscale_funnel_port_in_use",
            "error": f"Tailscale Funnel port {port} is occupied by a non-Stratosphere backend; refusing to overwrite.",
        }

    snap = _snapshot_local_ingress_files(root)
    affected = ["stratosphere.service", "stratosphere-ingress-proxy.service"]
    created_listener = False

    def _rollback_all(code: str, msg: str, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        funnel_rolled_back = _rollback_tailscale_funnel_port(ts_bin, int(port)) if created_listener else False
        _restore_local_ingress_files(snap, services_to_reload=affected)
        out: dict[str, Any] = {
            "ok": False,
            "error_code": code,
            "error": msg,
            "funnel_rolled_back": funnel_rolled_back,
        }
        if extra:
            out.update(extra)
        return out

    try:
        if not already_owned:
            fr = subprocess.run(
                [ts_bin, "funnel", "--bg", f"--https={int(port)}", f"http://127.0.0.1:{int(proxy_port)}"],
                capture_output=True,
                text=True,
                timeout=20,
            )
            if fr.returncode != 0:
                return {
                    "ok": False,
                    "error_code": "tailscale_funnel_enable_failed",
                    "error": (fr.stderr or fr.stdout or "tailscale funnel failed").strip(),
                }
            created_listener = True

        write_service_env_atomic(
            {
                "STRATOSPHERE_PUBLIC_BASE_URL": expected_origin,
                "STRATOSPHERE_INGRESS_HOST": dns_name,
            },
            state_root=root,
        )
        reloaded = reload_systemd_services(affected)
        failed = {k: v for k, v in reloaded.items() if isinstance(v, str) and v.startswith("error:")}
        if failed:
            return _rollback_all("service_reload_failed", f"Failed to reload services: {failed}")

        if verify_public:
            ver = verify_spark_public_ingress(expected_origin, transport=verify_transport)
            if not ver["verified"]:
                return _rollback_all(
                    ver.get("error_code") or "spark_public_ingress_verification_failed",
                    f"Shared Spark public ingress verification failed on {expected_origin}.",
                    extra={"checks": ver.get("checks", [])},
                )
    except Exception as exc:
        return _rollback_all("tailscale_funnel_apply_failed", str(exc))

    return {
        "ok": True,
        "public_base_url": expected_origin,
        "ingress_host": dns_name,
        "port": int(port),
        "reused_existing_listener": already_owned,
        "reloaded_services": reloaded,
    }


def verify_spark_public_ingress(
    public_base_url: str,
    *,
    timeout: float = 8.0,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Actively verify Spark's shared public HTTPS origin (preserving non-default ports like :8443).

    Verifies RFC 8414 OAuth AS metadata (issuer AND all advertised endpoint URLs),
    RFC 9728 Protected Resource metadata, and HTTP 403 blocking on private Stratosphere control routes.
    """
    origin = (public_base_url or "").strip().rstrip("/")
    if not origin.startswith("https://"):
        return {
            "verified": False,
            "error_code": "invalid_spark_origin",
            "error": "Spark public base URL must use HTTPS.",
            "checks": [],
        }
    checks: list[dict[str, Any]] = []
    all_ok = True
    kwargs: dict[str, Any] = {"timeout": timeout, "follow_redirects": False, "trust_env": False}
    if transport is not None:
        kwargs["transport"] = transport

    with httpx.Client(**kwargs) as client:
        # 1. RFC 8414 OAuth AS metadata (must preserve exact origin including :8443 on ALL endpoints!)
        as_url = f"{origin}/.well-known/oauth-authorization-server"
        try:
            r_as = client.get(as_url)
            ok_as = r_as.status_code == 200
            detail = ""
            if ok_as:
                j = r_as.json()
                expected_fields = {
                    "issuer": origin,
                    "authorization_endpoint": f"{origin}/v1/oauth/spark/authorize",
                    "token_endpoint": f"{origin}/v1/oauth/spark/token",
                    "registration_endpoint": f"{origin}/v1/oauth/spark/register",
                    "revocation_endpoint": f"{origin}/v1/oauth/spark/revoke",
                }
                mismatches = [
                    f"{k}={j.get(k)!r}"
                    for k, exp in expected_fields.items()
                    if j.get(k) != exp
                ]
                if mismatches:
                    ok_as = False
                    detail = "endpoint_mismatch:" + ",".join(mismatches)
            checks.append({"label": "spark_oauth_as_metadata", "url": as_url, "status": r_as.status_code, "ok": ok_as, **({"detail": detail} if detail else {})})
            if not ok_as:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "spark_oauth_as_metadata", "url": as_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 2. RFC 9728 Protected Resource metadata
        pr_url = f"{origin}/.well-known/oauth-protected-resource"
        try:
            r_pr = client.get(pr_url)
            ok_pr = r_pr.status_code == 200
            detail = ""
            if ok_pr:
                j = r_pr.json()
                if j.get("resource") != origin or origin not in (j.get("authorization_servers") or []):
                    ok_pr = False
                    detail = f"resource_mismatch:{j.get('resource')}"
            checks.append({"label": "spark_oauth_pr_metadata", "url": pr_url, "status": r_pr.status_code, "ok": ok_pr, **({"detail": detail} if detail else {})})
            if not ok_pr:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "spark_oauth_pr_metadata", "url": pr_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 3. Private control API endpoints MUST return HTTP 403
        for priv_path, label in (
            ("/v1/accounts", "private_accounts_blocked"),
            ("/v1/operations/unresolved", "private_ops_blocked"),
        ):
            p_url = f"{origin}{priv_path}"
            try:
                rp = client.get(p_url)
                okp = rp.status_code == 403
                checks.append({"label": label, "url": p_url, "status": rp.status_code, "ok": okp})
                if not okp:
                    all_ok = False
            except Exception as exc:
                checks.append({"label": label, "url": p_url, "status": None, "ok": False, "error": str(exc)})
                all_ok = False

    return {
        "verified": all_ok,
        "public_base_url": origin,
        "checks": checks,
        "error_code": None if all_ok else "spark_public_ingress_verification_failed",
    }


def verify_ocliv_upstream_oauth_publication(
    public_base_url: str,
    *,
    timeout: float = 8.0,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Actively verify an Ocliv single-host `upstream-oauth` publication (https://RELAY/r/PUB_ID).

    Verifies RFC 9728 path-inserted PRM, RFC 8414 path-inserted AS metadata (issuer + all endpoints),
    unauthenticated MCP 401 denial, and private API route denial.
    """
    base = (public_base_url or "").strip().rstrip("/")
    parsed = urlsplit(base)
    path = parsed.path.rstrip("/")
    if parsed.scheme != "https" or not parsed.hostname or not re.fullmatch(r"/r/[A-Za-z0-9_-]{3,80}", path):
        return {
            "verified": False,
            "error_code": "invalid_ocliv_publication_base_url",
            "error": f"Expected https://<relay>/r/<pub_id>, got {base!r}",
            "checks": [],
        }
    origin = f"{parsed.scheme}://{parsed.netloc}"
    expected_issuer = f"{base}/oauth"
    expected_resource = f"{base}/mcp"
    prm_url = f"{origin}/.well-known/oauth-protected-resource{path}/mcp"
    as_url = f"{origin}/.well-known/oauth-authorization-server{path}/oauth"

    checks: list[dict[str, Any]] = []
    all_ok = True
    kwargs: dict[str, Any] = {"timeout": timeout, "follow_redirects": False, "trust_env": False}
    if transport is not None:
        kwargs["transport"] = transport

    with httpx.Client(**kwargs) as client:
        # 1. RFC 9728 path-inserted Protected Resource Metadata
        try:
            r_pr = client.get(prm_url)
            ok_pr = r_pr.status_code == 200
            detail = ""
            if ok_pr:
                j = r_pr.json()
                if j.get("resource") != expected_resource or expected_issuer not in (j.get("authorization_servers") or []):
                    ok_pr = False
                    detail = f"prm_mismatch:resource={j.get('resource')!r},as={j.get('authorization_servers')!r}"
            checks.append({"label": "ocliv_rfc9728_prm", "url": prm_url, "status": r_pr.status_code, "ok": ok_pr, **({"detail": detail} if detail else {})})
            if not ok_pr:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "ocliv_rfc9728_prm", "url": prm_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 2. RFC 8414 path-inserted Authorization Server Metadata
        try:
            r_as = client.get(as_url)
            ok_as = r_as.status_code == 200
            detail = ""
            if ok_as:
                j = r_as.json()
                expected_eps = {
                    "issuer": expected_issuer,
                    "authorization_endpoint": f"{expected_issuer}/authorize",
                    "token_endpoint": f"{expected_issuer}/token",
                    "revocation_endpoint": f"{expected_issuer}/revoke",
                }
                mismatches = [f"{k}={j.get(k)!r}" for k, exp in expected_eps.items() if j.get(k) != exp]
                if mismatches:
                    ok_as = False
                    detail = "as_mismatch:" + ",".join(mismatches)
            checks.append({"label": "ocliv_rfc8414_as", "url": as_url, "status": r_as.status_code, "ok": ok_as, **({"detail": detail} if detail else {})})
            if not ok_as:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "ocliv_rfc8414_as", "url": as_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 3. Unauthenticated POST /r/<pub_id>/mcp MUST return 401
        try:
            r_mcp = client.post(expected_resource, json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
            ok_mcp = r_mcp.status_code == 401
            checks.append({"label": "ocliv_mcp_unauth_401", "url": expected_resource, "status": r_mcp.status_code, "ok": ok_mcp})
            if not ok_mcp:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "ocliv_mcp_unauth_401", "url": expected_resource, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

        # 4. Private API route MUST be denied (400/403/404)
        priv_url = f"{base}/api/subscriptions"
        try:
            r_priv = client.get(priv_url)
            ok_priv = r_priv.status_code in (400, 403, 404, 421)
            checks.append({"label": "ocliv_private_api_denied", "url": priv_url, "status": r_priv.status_code, "ok": ok_priv})
            if not ok_priv:
                all_ok = False
        except Exception as exc:
            checks.append({"label": "ocliv_private_api_denied", "url": priv_url, "status": None, "ok": False, "error": str(exc)})
            all_ok = False

    return {
        "verified": all_ok,
        "public_base_url": base,
        "issuer": expected_issuer,
        "resource": expected_resource,
        "prm_url": prm_url,
        "as_metadata_url": as_url,
        "checks": checks,
        "error_code": None if all_ok else "ocliv_upstream_oauth_verification_failed",
    }


def _atomic_write_json_0600(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, json.dumps(payload, indent=2, sort_keys=True).encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def get_installation_id(state_root: Optional[Path] = None) -> str:
    """Return a durable installation UUID for this Stratosphere state root (STS-R15-003)."""
    root = state_root or state_root_dir()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    id_path = root / "installation_id"
    if id_path.is_file() and not id_path.is_symlink():
        val = id_path.read_text(encoding="utf-8").strip()
        if val:
            return val
    inst_id = f"strat-inst-{uuid.uuid4().hex}"
    tmp = id_path.with_suffix(".tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, (inst_id + "\n").encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, id_path)
    os.chmod(id_path, 0o600)
    return inst_id


def load_ocliv_provisioning_records(state_root: Optional[Path] = None) -> dict[str, dict[str, Any]]:
    root = state_root or state_root_dir()
    p = root / "ocliv_provisioning.json"
    if not p.is_file() or p.is_symlink():
        return {}
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


class ProvisioningConflictError(RuntimeError):
    """Raised when a stale or concurrent provisioning operation conflicts with a newer generation (STS-R16-004)."""


def save_ocliv_provisioning_record(
    role: str,
    record: dict[str, Any],
    state_root: Optional[Path] = None,
    *,
    expected_generation: Optional[int] = None,
) -> int:
    """Persist a provisioning record with optional generation CAS check (STS-R16-004)."""
    root = state_root or state_root_dir()
    lock_dir = root / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_fd = os.open(str(lock_dir / "ocliv_provisioning.lock"), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        recs = load_ocliv_provisioning_records(root)
        cur = recs.get(role) if isinstance(recs.get(role), dict) else {}
        cur_gen = int(cur.get("generation") or 0)
        if expected_generation is not None and cur_gen != int(expected_generation):
            raise ProvisioningConflictError(
                f"Provisioning record conflict for '{role}': expected generation {expected_generation}, observed {cur_gen}"
            )
        next_gen = cur_gen + 1
        recs[role] = {
            **record,
            "generation": next_gen,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        _atomic_write_json_0600(root / "ocliv_provisioning.json", recs)
        return next_gen
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def _is_loopback_port_available(port: int) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def load_port_reservations(state_root: Optional[Path] = None) -> dict[str, dict[str, Any]]:
    root = state_root or state_root_dir()
    p = root / "port_reservations.json"
    if not p.is_file() or p.is_symlink():
        return {}
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def reserve_spark_publication_port(
    role: str,
    *,
    account_id: Optional[str] = None,
    state_root: Optional[Path] = None,
    base_port: int = 8784,
    check_os_socket: bool = True,
) -> int:
    """Transactionally reserve a loopback port >= 8784 for a Spark publication (STS-R15-008).

    Uses a cross-process flock, checks both persisted publications and active reservations,
    validates actual OS socket availability on 127.0.0.1, and persists the reservation
    atomically before returning.
    """
    root = state_root or state_root_dir()
    lock_dir = root / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_fd = os.open(str(lock_dir / "port_reservations.lock"), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        pubs = load_ocliv_publications(root)
        reservations = load_port_reservations(root)

        existing_pub = pubs.get(role)
        if isinstance(existing_pub, dict) and isinstance(existing_pub.get("port"), int) and int(existing_pub["port"]) >= base_port:
            port = int(existing_pub["port"])
            reservations[role] = {
                "port": port,
                "account_id": account_id or existing_pub.get("account_id"),
                "reserved_at": reservations.get(role, {}).get("reserved_at") or datetime.now(timezone.utc).isoformat(),
                "finalized": True,
            }
            _atomic_write_json_0600(root / "port_reservations.json", reservations)
            return port

        existing_res = reservations.get(role)
        if isinstance(existing_res, dict) and isinstance(existing_res.get("port"), int) and int(existing_res["port"]) >= base_port:
            return int(existing_res["port"])

        used = {8771, 8772, 8773, 8781, 8782, 8783, 8798, 8799}
        for rec in pubs.values():
            if isinstance(rec, dict) and isinstance(rec.get("port"), int):
                used.add(int(rec["port"]))
        for rec in reservations.values():
            if isinstance(rec, dict) and isinstance(rec.get("port"), int):
                used.add(int(rec["port"]))

        port = base_port
        while port <= 65535:
            if port not in used and (not check_os_socket or _is_loopback_port_available(port)):
                reservations[role] = {
                    "port": port,
                    "account_id": account_id,
                    "reserved_at": datetime.now(timezone.utc).isoformat(),
                    "finalized": False,
                }
                _atomic_write_json_0600(root / "port_reservations.json", reservations)
                return port
            port += 1
        raise RuntimeError(f"No available loopback port found starting at {base_port} for '{role}'")
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def release_spark_publication_port(role: str, *, state_root: Optional[Path] = None) -> bool:
    """Release a persisted Spark port reservation after confirmed cleanup (STS-R15-008)."""
    root = state_root or state_root_dir()
    lock_dir = root / "locks"
    lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_fd = os.open(str(lock_dir / "port_reservations.lock"), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        reservations = load_port_reservations(root)
        if role not in reservations:
            return False
        reservations.pop(role, None)
        _atomic_write_json_0600(root / "port_reservations.json", reservations)
        return True
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def allocate_spark_publication_port(
    role: str,
    *,
    account_id: Optional[str] = None,
    state_root: Optional[Path] = None,
    base_port: int = 8784,
) -> int:
    """Backwards-compatible wrapper around transactional `reserve_spark_publication_port`."""
    return reserve_spark_publication_port(
        role,
        account_id=account_id,
        state_root=state_root,
        base_port=base_port,
        check_os_socket=True,
    )


def cleanup_legacy_dots_probe_grants(
    state_root: Optional[Path] = None,
    *,
    instances: Optional[tuple[str, ...]] = None,
    remove_legacy_env: bool = True,
) -> dict[str, Any]:
    """Remove legacy Stratosphere SQLite probe grants (`stratosphere-ocliv-probe`) while preserving all user OAuth grants (STS-R15-002)."""
    import sqlite3

    root = state_root or state_root_dir()
    targets = instances or ALLOWED_DOTS_INSTANCES
    removed_grants: dict[str, int] = {}
    removed_envs: list[str] = []
    for inst in targets:
        db_path = root / "dots-bridges" / inst / "data" / "bridge.sqlite3"
        if db_path.is_file() and not db_path.is_symlink():
            try:
                with sqlite3.connect(str(db_path), timeout=15) as conn:
                    tbl = conn.execute(
                        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='oauth_grants'"
                    ).fetchone()
                    if tbl is not None:
                        cur = conn.execute("DELETE FROM oauth_grants WHERE grant_id = 'stratosphere-ocliv-probe'")
                        conn.commit()
                        if cur.rowcount > 0:
                            removed_grants[inst] = int(cur.rowcount)
            except Exception:
                pass
        if remove_legacy_env:
            legacy_env = root / f"ocliv-probe-{inst}.env"
            if legacy_env.exists() and not legacy_env.is_symlink():
                try:
                    legacy_env.unlink()
                    removed_envs.append(str(legacy_env))
                except OSError:
                    pass
    return {"removed_grants": removed_grants, "removed_legacy_envs": removed_envs}


def _read_raw_probe_token(probe_env: Path) -> Optional[str]:
    """Read OCLIV_UPSTREAM_MCP_TOKEN from a mode-0600 non-symlink probe env file regardless of expiry."""
    try:
        fd = os.open(str(probe_env), os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or st.st_size > 4096:
            return None
        raw = os.read(fd, 4096).decode("utf-8", errors="replace")
    finally:
        os.close(fd)
    for line in raw.splitlines():
        if line.startswith("OCLIV_UPSTREAM_MCP_TOKEN="):
            tok = line.split("=", 1)[1].strip()
            return tok or None
    return None


def _ensure_local_probe_env(
    role: str,
    *,
    state_root: Path,
    ttl_seconds: int = 1800,
    reuse_expired_token: bool = False,
) -> Path:
    """Provision a short-lived, zero-tool-scope readiness probe token file (mode 0600, zero DB writes) (STS-R17-002).

    Honored ONLY by the real Dots Bridge (`scopes=[]`) or real Spark MCP app (`initialize`/`tools/list` only)
    for Ocliv's post-handoff `runMCPProbeWithBearer` check. Never grants `events:read`, `messages:reply`,
    or task execution, and never touches Dots Bridge's SQLite `oauth_grants` table.
    """
    from .ingress_proxy import probe_env_path_for_role, read_scoped_probe_token

    probe_env = probe_env_path_for_role(role, state_root)
    probe_env.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(probe_env.parent, 0o700)
    existing = _read_raw_probe_token(probe_env) if reuse_expired_token else read_scoped_probe_token(probe_env)
    token = existing or f"strat-readiness-{secrets.token_urlsafe(32)}"
    expires_at = int(time.time()) + max(60, int(ttl_seconds))
    tmp = probe_env.with_suffix(".env.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(
            fd,
            f"OCLIV_UPSTREAM_MCP_TOKEN={token}\nSTRATOSPHERE_PROBE_EXPIRES_AT={expires_at}\n".encode("utf-8"),
        )
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, probe_env)
    os.chmod(probe_env, 0o600)
    return probe_env


def _remove_local_probe_env(role: str, *, state_root: Path) -> bool:
    from .ingress_proxy import probe_env_path_for_role

    probe_env = probe_env_path_for_role(role, state_root)
    if probe_env.exists() and not probe_env.is_symlink():
        probe_env.unlink()
        return True
    return False


def _find_ocliv_publisher_unit_instance(svc_name: str, ocliv_cfg_dir: Optional[Path] = None) -> Optional[str]:
    cfg_dir = ocliv_cfg_dir or (Path.home() / ".config" / "ocliv")
    if not cfg_dir.is_dir():
        return None
    for env_p in sorted(cfg_dir.glob("service-*.env")):
        if env_p.is_symlink():
            continue
        try:
            txt = env_p.read_text(encoding="utf-8")
        except Exception:
            continue
        if f"OCLIV_NAME={svc_name}" in txt.splitlines():
            stem = env_p.stem
            if stem.startswith("service-"):
                return stem[len("service-") :]
    return None


def _install_ocliv_probe_dropin(
    svc_name: str,
    probe_env_path: Path,
    *,
    role: Optional[str] = None,
    state_root: Optional[Path] = None,
    ocliv_cfg_dir: Optional[Path] = None,
    systemd_user_dir: Optional[Path] = None,
    unit_prefix: str = "ocliv",
) -> tuple[Optional[str], Optional[str]]:
    """Attach a private 0600 systemd drop-in with automatic ExecStartPre readiness probe renewal.

    Refreshes a short-lived (600s) zero-tool-scope readiness probe token before every unattended
    systemd start/restart so no long-lived static probe credential remains valid while running.
    Returns (unit_instance, error_message).
    """
    unit_instance = _find_ocliv_publisher_unit_instance(svc_name, ocliv_cfg_dir=ocliv_cfg_dir)
    if not unit_instance:
        return None, None
    sd_dir = systemd_user_dir or (Path.home() / ".config" / "systemd" / "user")
    unit_name = f"{unit_prefix}-publisher@{unit_instance}.service"
    dropin_dir = sd_dir / f"{unit_name}.d"
    dropin_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    dropin_file = dropin_dir / "10-stratosphere-probe.conf"
    lines = ["[Service]"]
    if role and state_root is not None:
        import sys as _sys

        py_exe = _sys.executable
        refresh_code = (
            f"from pathlib import Path; "
            f"from stratosphere.enrollment import _ensure_local_probe_env; "
            f"_ensure_local_probe_env({role!r}, state_root=Path({str(state_root)!r}), ttl_seconds=600, reuse_expired_token=True)"
        )
        lines.append(f'ExecStartPre="{py_exe}" -c "{refresh_code}"')
    lines.append(f"EnvironmentFile={probe_env_path}")
    content = "\n".join(lines) + "\n"
    tmp = dropin_file.with_suffix(".conf.tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, content.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dropin_file)
    os.chmod(dropin_file, 0o600)
    if shutil.which("systemctl"):
        dr = subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, text=True, timeout=15)
        if dr.returncode != 0:
            return unit_instance, f"systemctl daemon-reload failed: {(dr.stderr or dr.stdout).strip()}"
        rr = subprocess.run(
            ["systemctl", "--user", "restart", unit_name],
            capture_output=True,
            text=True,
            timeout=20,
        )
        if rr.returncode != 0:
            return unit_instance, f"systemctl restart {unit_name} failed: {(rr.stderr or rr.stdout).strip()}"
    return unit_instance, None


def _remove_ocliv_probe_dropin(
    svc_name: str,
    *,
    ocliv_cfg_dir: Optional[Path] = None,
    systemd_user_dir: Optional[Path] = None,
    unit_prefix: str = "ocliv",
) -> bool:
    """Remove Stratosphere's probe drop-in for svc_name if present."""
    unit_instance = _find_ocliv_publisher_unit_instance(svc_name, ocliv_cfg_dir=ocliv_cfg_dir)
    if not unit_instance:
        return False
    sd_dir = systemd_user_dir or (Path.home() / ".config" / "systemd" / "user")
    dropin_file = sd_dir / f"{unit_prefix}-publisher@{unit_instance}.service.d" / "10-stratosphere-probe.conf"
    if dropin_file.exists() and not dropin_file.is_symlink():
        dropin_file.unlink()
        try:
            dropin_file.parent.rmdir()
        except OSError:
            pass
        if shutil.which("systemctl"):
            subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, text=True, timeout=15)
        return True
    return False


def _is_owned_unregistered_ocliv_service(
    info: dict[str, Any],
    *,
    svc_name: str,
    local_port: int,
    local_key_id: str,
    prov_record: Optional[dict[str, Any]],
    ocliv_cfg_dir: Optional[Path] = None,
) -> bool:
    """Verify whether an existing unregistered Ocliv service belongs to this Stratosphere installation (STS-R15-003).

    NEVER infers ownership from service name alone. Requires matching local_url/port,
    upstream-oauth profile, and either matching durable provisioning intent or matching
    owner_key_id in Ocliv's authoritative services.json record.
    """
    if str(info.get("publication_id") or "").strip():
        return False
    if str(info.get("auth_profile") or "").strip() != "upstream-oauth":
        return False
    if str(info.get("relay_state") or "").strip() not in ("not_registered", ""):
        return False
    svc_rec = _lookup_ocliv_service_record(svc_name, ocliv_cfg_dir=ocliv_cfg_dir)
    if isinstance(svc_rec, dict):
        local_url = str(svc_rec.get("local_url") or "").strip()
        if local_url:
            tp = urlsplit(local_url)
            if tp.hostname not in ("127.0.0.1", "localhost", "::1") or tp.port != int(local_port):
                return False
        ident = svc_rec.get("identity") if isinstance(svc_rec.get("identity"), dict) else {}
        owner_key = str(ident.get("owner_key_id") or "").strip()
        if owner_key and owner_key != str(local_key_id).strip():
            return False
        if owner_key == str(local_key_id).strip() and local_url:
            return True
    if isinstance(prov_record, dict):
        if (
            prov_record.get("service_name") == svc_name
            and prov_record.get("device_key_id") == local_key_id
            and int(prov_record.get("local_port") or 0) == int(local_port)
        ):
            return True
    return False


def configure_ocliv_upstream_oauth_publication(
    role: str,
    local_port: int,
    *,
    service_name: Optional[str] = None,
    account_id: Optional[str] = None,
    state_root: Optional[Path] = None,
    verify_public: bool = False,
    verify_transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Provision or safely resume one dedicated Ocliv `upstream-oauth` MCP publication (STS-R15-001..008).

    - Persists durable provisioning intent (`ocliv_provisioning.json`) BEFORE external mutation.
    - Uses strictly local-only, discovery-only probe env in `ingress_proxy.py` (never writes to Dots Bridge SQLite).
    - Cleans up legacy `stratosphere-ocliv-probe` SQLite rows for Dot roles automatically.
    - Reserves & activates fail-closed provisional bootstrap listener for Spark roles before calling `ocliv host`.
    - Reconciles authoritative Ocliv status after every `ocliv host` call (including nonzero exits).
    - Validates publication metadata through the unified authoritative validator `_validate_ocliv_publication_metadata`.
    - Tracks all mutated resources and records compensation failures rather than silently discarding them.
    """
    root = state_root or state_root_dir()
    ocliv_bin, ocliv_env, ocliv_cfg_dir, unit_prefix = stratosphere_ocliv_command_context(root)
    if not ocliv_bin:
        return {"ok": False, "error_code": "ocliv_missing", "error": "ocliv binary not found"}

    disc = discover_ingress_options(root)
    local_key_id = str(disc.get("ocliv", {}).get("key_id") or "").strip()
    if not local_key_id:
        return {"ok": False, "error_code": "ocliv_missing_local_key_id", "error": "Could not establish local Ocliv device key_id."}

    is_spark_role = role == "spark" or role.startswith("spark:")
    is_dot_role = role in ALLOWED_DOTS_INSTANCES
    svc_name = service_name or f"stratosphere-{role.replace(':', '-')}"
    installation_id = get_installation_id(root)

    # STS-R16-004: Serialize provisioning operations per role with a cross-process flock
    safe_role_lock = re.sub(r"[^A-Za-z0-9_.-]+", "-", role.strip()) or "unknown"
    role_lock_dir = root / "locks"
    role_lock_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    role_lock_fd = os.open(str(role_lock_dir / f"provisioning-{safe_role_lock}.lock"), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(role_lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(role_lock_fd)
        return {
            "ok": False,
            "error_code": "provisioning_in_progress",
            "error": f"Another provisioning operation is already active for '{role}'. Wait for it to finish and retry.",
        }

    try:
        return _configure_ocliv_upstream_oauth_locked(
            role=role,
            local_port=local_port,
            svc_name=svc_name,
            account_id=account_id,
            root=root,
            ocliv_bin=ocliv_bin,
            ocliv_env=ocliv_env,
            ocliv_cfg_dir=ocliv_cfg_dir,
            unit_prefix=unit_prefix,
            local_key_id=local_key_id,
            expected_relay_origin=str(disc.get("ocliv", {}).get("relay") or "").strip() or None,
            installation_id=installation_id,
            is_spark_role=is_spark_role,
            is_dot_role=is_dot_role,
            verify_public=verify_public,
            verify_transport=verify_transport,
        )
    finally:
        fcntl.flock(role_lock_fd, fcntl.LOCK_UN)
        os.close(role_lock_fd)


def _configure_ocliv_upstream_oauth_locked(
    *,
    role: str,
    local_port: int,
    svc_name: str,
    account_id: Optional[str],
    root: Path,
    ocliv_bin: str,
    ocliv_env: dict[str, str],
    ocliv_cfg_dir: Path,
    unit_prefix: str,
    local_key_id: str,
    expected_relay_origin: Optional[str],
    installation_id: str,
    is_spark_role: bool,
    is_dot_role: bool,
    verify_public: bool,
    verify_transport: Optional[httpx.BaseTransport],
) -> dict[str, Any]:
    from .ingress_proxy import resource_file_path_for_role

    local_snapshot = _snapshot_local_ingress_files(root)
    persisted_pubs = load_ocliv_publications(root)
    prior_prov = load_ocliv_provisioning_records(root).get(role)
    prior_gen = int(prior_prov.get("generation") or 0) if isinstance(prior_prov, dict) else 0
    # STS-R16-004: Preserve original operation_id across retries of an incomplete operation
    if (
        isinstance(prior_prov, dict)
        and prior_prov.get("operation_id")
        and prior_prov.get("stage") not in ("PROVIDER_QUALIFIED", "AWAITING_PROVIDER_AUTHORIZATION")
    ):
        operation_id = str(prior_prov["operation_id"])
    else:
        operation_id = f"prov-{uuid.uuid4().hex[:16]}"

    resource_file = resource_file_path_for_role(role, root, account_id=account_id)
    resource_file.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(resource_file.parent, 0o700)
    probe_token_file = _ensure_local_probe_env(role, state_root=root, ttl_seconds=1800)

    created_in_this_attempt: list[tuple[str, str]] = []
    affected_services: list[str] = []

    prov_state: dict[str, Any] = {
        "installation_id": installation_id,
        "operation_id": operation_id,
        "provider": "gemini-spark" if is_spark_role else ("openai-dots" if is_dot_role else role),
        "role": role,
        "account_id": account_id,
        "service_name": svc_name,
        "local_port": int(local_port),
        "device_key_id": local_key_id,
        "resource_file": str(resource_file),
        "probe_token_file": str(probe_token_file),
        "expected_relay_origin": expected_relay_origin,
        "publication_id": (persisted_pubs.get(role) or {}).get("publication_id") if isinstance(persisted_pubs.get(role), dict) else None,
        "public_base_url": None,
        "oauth_issuer": None,
        "mcp_resource_url": None,
        "stage": "INTENT_RECORDED",
        "prior_config": persisted_pubs.get(role),
        "pending_compensation": [],
        "error": None,
    }
    prov_gen = save_ocliv_provisioning_record(role, prov_state, root, expected_generation=prior_gen)

    def _advance(stage: str, **updates: Any) -> None:
        nonlocal prov_gen
        prov_state.update(updates)
        prov_state["stage"] = stage
        prov_gen = save_ocliv_provisioning_record(role, prov_state, root, expected_generation=prov_gen)

    def _fail_rb(code: str, msg: str, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        nonlocal prov_gen
        rolled_back, unresolved_rec = _rollback_ocliv_publications(ocliv_bin, created_in_this_attempt, state_root=root, env=ocliv_env)
        restored = _restore_local_ingress_files(local_snapshot, services_to_reload=affected_services)
        prov_state["error"] = {"code": code, "message": msg}
        prov_state["pending_compensation"] = unresolved_rec
        prov_state["stage"] = "FAILED"
        prov_gen = save_ocliv_provisioning_record(role, prov_state, root, expected_generation=prov_gen)
        out: dict[str, Any] = {
            "ok": False,
            "error_code": code,
            "error": msg,
            "operation_id": operation_id,
            "stage": prov_state["stage"],
            "rolled_back": rolled_back,
            "unresolved_reconciliation": unresolved_rec,
            "restored_services": restored,
        }
        if extra:
            out.update(extra)
        return out

    try:
        # Clean up any legacy SQLite probe grant for Dot roles (STS-R15-002)
        if is_dot_role:
            cleanup_legacy_dots_probe_grants(root, instances=(role,), remove_legacy_env=True)

        # STS-R17-001: Configure resource-file consumer AND ingress listener BEFORE invoking Ocliv!
        if is_spark_role:
            reserved_port = reserve_spark_publication_port(
                role,
                account_id=account_id,
                state_root=root,
                base_port=int(local_port) if int(local_port) >= 8784 else 8784,
                check_os_socket=False if role in load_port_reservations(root) or role in persisted_pubs else True,
            )
            local_port = reserved_port
            prov_state["local_port"] = int(local_port)
            _advance("LOCAL_LISTENER_RESERVED", local_port=int(local_port))
            if role not in persisted_pubs:
                if resource_file.exists() and not resource_file.is_symlink():
                    resource_file.unlink(missing_ok=True)
                affected_services = ["stratosphere-ingress-proxy.service"]
                boot_reload = reload_systemd_services(["stratosphere-ingress-proxy.service"])
                bad_boot = {k: v for k, v in boot_reload.items() if isinstance(v, str) and v.startswith("error:")}
                if bad_boot:
                    return _fail_rb("provisional_listener_reload_failed", f"Failed to activate Spark listener: {bad_boot}")
        elif is_dot_role:
            _advance("LOCAL_LISTENER_RESERVED", local_port=int(local_port))
            cfg_p = root / "dots-bridges" / role / "bridge.toml"
            if cfg_p.is_file():
                bridge_updates: dict[str, Any] = {
                    "resource_file": str(resource_file),
                    "probe_token_file": str(probe_token_file),
                }
                if expected_relay_origin:
                    bridge_updates["expected_relay_origin"] = expected_relay_origin
                update_bridge_toml_atomic(cfg_p, bridge_updates)
            if role not in persisted_pubs and resource_file.exists() and not resource_file.is_symlink():
                resource_file.unlink(missing_ok=True)
            affected_services = [f"stratosphere-{role}.service", "stratosphere-ingress-proxy.service"]
            boot_reload = reload_systemd_services(affected_services)
            bad_boot = {k: v for k, v in boot_reload.items() if isinstance(v, str) and v.startswith("error:")}
            if bad_boot:
                return _fail_rb("dots_resource_bootstrap_reload_failed", f"Failed to activate Dots resource-file mode: {bad_boot}")
        else:
            _advance("LOCAL_LISTENER_RESERVED", local_port=int(local_port))

        kind, payload = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
        if kind in ("query_failed", "malformed"):
            return _fail_rb(f"ocliv_status_{kind}", str(payload))

        need_host_call = False
        info: dict[str, Any] = {}
        if kind == "found":
            info = payload
            known = persisted_pubs.get(role) or {}
            pub_id = str(info.get("publication_id") or "").strip()
            if known and pub_id and known.get("publication_id") == pub_id:
                need_host_call = False
            elif _is_owned_unregistered_ocliv_service(
                info,
                svc_name=svc_name,
                local_port=int(local_port),
                local_key_id=local_key_id,
                prov_record=prior_prov,
                ocliv_cfg_dir=ocliv_cfg_dir,
            ):
                need_host_call = True
            else:
                return _fail_rb(
                    "unrelated_ocliv_service_collision",
                    f"Existing Ocliv service '{svc_name}' is not owned by this Stratosphere installation.",
                )
        else:
            need_host_call = True

        if need_host_call:
            _advance("PUBLICATION_ALLOCATING")
            # Attach scoped readiness probe drop-in with ExecStartPre auto-renewal if service unit exists
            _unit_pre, pre_err = _install_ocliv_probe_dropin(
                svc_name,
                probe_token_file,
                role=role,
                state_root=root,
                ocliv_cfg_dir=ocliv_cfg_dir,
                unit_prefix=unit_prefix,
            )
            if pre_err:
                return _fail_rb("ocliv_probe_dropin_failed", pre_err)

            host_cmd = [
                ocliv_bin,
                "host",
                "mcp",
                str(int(local_port)),
                "--name",
                svc_name,
                "--auth",
                "upstream-oauth",
                "--resource-file",
                str(resource_file),
            ]
            hr = subprocess.run(host_cmd, capture_output=True, text=True, timeout=60, env=ocliv_env)
            if hr.returncode != 0:
                # First `ocliv host` creates service-<unit>.env; attach our 0600 readiness probe drop-in and retry once
                unit_inst2, dropin_err2 = _install_ocliv_probe_dropin(
                    svc_name,
                    probe_token_file,
                    role=role,
                    state_root=root,
                    ocliv_cfg_dir=ocliv_cfg_dir,
                    unit_prefix=unit_prefix,
                )
                if dropin_err2:
                    return _fail_rb("ocliv_probe_dropin_failed", dropin_err2)
                if unit_inst2:
                    time.sleep(2.0)
                    hr = subprocess.run(host_cmd, capture_output=True, text=True, timeout=60, env=ocliv_env)
            # Always reconcile authoritative status even if `ocliv host` returned nonzero (STS-R15-003)
            kind2, payload2 = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
            if kind2 != "found":
                if hr.returncode != 0:
                    return _fail_rb("ocliv_host_failed", f"ocliv host mcp failed for {svc_name}: {(hr.stderr or hr.stdout).strip()}")
                created_in_this_attempt.append((svc_name, ""))
                return _fail_rb(f"ocliv_post_create_{kind2}", f"Created '{svc_name}' but status returned {kind2}: {payload2}")
            info = payload2
            pub_id_now = str(info.get("publication_id") or "").strip()
            if pub_id_now:
                created_in_this_attempt.append((svc_name, pub_id_now))
            elif hr.returncode != 0:
                return _fail_rb("ocliv_host_failed", f"ocliv host mcp failed for {svc_name}: {(hr.stderr or hr.stdout).strip()}")

        # Allocation-phase metadata validation (relaxed runtime check only before OAuth context is persisted)
        valid_meta, meta_code, meta_msg = _validate_ocliv_publication_metadata(
            info,
            svc_name=svc_name,
            proxy_port=int(local_port),
            local_key_id=local_key_id,
            require_origin_only=False,
            expected_protocol="mcp",
            expected_auth_profile="upstream-oauth",
            require_runtime_verified=False,
            ocliv_cfg_dir=ocliv_cfg_dir,
        )
        if not valid_meta:
            return _fail_rb(meta_code, meta_msg)

        pub_id = str(info["publication_id"]).strip()
        auth_key = str(info["authenticated_key_id"]).strip()
        pub_url = str(info["public_url"]).strip().rstrip("/")
        pub_base = pub_url[:-4] if pub_url.endswith("/mcp") else pub_url
        parsed = urlsplit(pub_base)

        _advance(
            "PUBLICATION_ALLOCATED",
            publication_id=pub_id,
            public_base_url=pub_base,
            oauth_issuer=f"{pub_base}/oauth",
            mcp_resource_url=f"{pub_base}/mcp",
        )

        pub_record: dict[str, Any] = {
            "service_name": svc_name,
            "publication_id": pub_id,
            "lease_id": str(info.get("lease_id") or "").strip(),
            "auth_profile": "upstream-oauth",
            "public_url": f"{pub_base}/mcp",
            "public_base_url": pub_base,
            "oauth_issuer": f"{pub_base}/oauth",
            "mcp_resource_url": f"{pub_base}/mcp",
            "hostname": (parsed.hostname or "").lower(),
            "port": int(local_port),
            "protocol": "mcp",
            "key_id": auth_key,
            "resource_file": str(resource_file),
            "probe_token_file": str(probe_token_file),
            "expected_relay_origin": expected_relay_origin,
            "installation_id": installation_id,
        }
        if account_id:
            pub_record["account_id"] = account_id

        verified_pubs = dict(persisted_pubs)
        verified_pubs[role] = pub_record
        save_ocliv_publications(verified_pubs, root)

        reloaded: dict[str, str] = {}
        if is_dot_role:
            affected_services = [f"stratosphere-{role}.service", "stratosphere-ingress-proxy.service"]
            cfg_p = root / "dots-bridges" / role / "bridge.toml"
            if cfg_p.is_file():
                update_bridge_toml_atomic(cfg_p, {"public_base_url": pub_base})
            write_service_env_atomic({DOTS_HOST_ENV_KEYS[role]: pub_base}, state_root=root)
            sync_trusted_bridges_json(root)
            reloaded = reload_systemd_services(affected_services)
        else:
            affected_services = ["stratosphere-ingress-proxy.service"]
            reloaded = reload_systemd_services(affected_services)

        failed_reloads = {k: v for k, v in reloaded.items() if isinstance(v, str) and v.startswith("error:")}
        if failed_reloads:
            return _fail_rb("service_reload_failed", f"Failed to reload affected services: {failed_reloads}")

        _advance("OAUTH_CONTEXT_CONFIGURED")

        # STS-R16-003: Require POSITIVE authoritative runtime verification (`require_runtime_verified=True`)
        # before advancing to `RUNTIME_VERIFIED`! Allow brief settle window after restarting local proxy/bridge.
        ok_rt, rt_code, rt_msg = False, "", ""
        for _attempt in range(12):
            kind_final, payload_final = (
                _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env)
                if ocliv_env is not None
                else _inspect_ocliv_service(ocliv_bin, svc_name)
            )
            if kind_final != "found":
                return _fail_rb(f"ocliv_runtime_status_{kind_final}", f"Could not verify runtime status for '{svc_name}': {payload_final}")
            info = payload_final
            ok_rt, rt_code, rt_msg = _validate_ocliv_publication_metadata(
                info,
                svc_name=svc_name,
                proxy_port=int(local_port),
                local_key_id=local_key_id,
                require_origin_only=False,
                expected_protocol="mcp",
                expected_auth_profile="upstream-oauth",
                require_runtime_verified=True,
                ocliv_cfg_dir=ocliv_cfg_dir,
            )
            if ok_rt or rt_code != "ocliv_service_not_serving":
                break
            time.sleep(0.5)
        if not ok_rt:
            return _fail_rb(rt_code, rt_msg)

        _advance("RUNTIME_VERIFIED")

        if verify_public:
            ver = verify_ocliv_upstream_oauth_publication(pub_base, transport=verify_transport)
            if not ver["verified"]:
                return _fail_rb(
                    ver.get("error_code") or "ocliv_upstream_oauth_verification_failed",
                    f"Public OAuth/MCP verification failed for {pub_base}.",
                    extra={"checks": ver.get("checks", [])},
                )
            _advance("PUBLIC_PROTOCOL_VERIFIED")

        _advance("AWAITING_PROVIDER_AUTHORIZATION")
    except Exception as exc:
        return _fail_rb("local_ingress_apply_failed", str(exc))

    return {
        "ok": True,
        "role": role,
        "operation_id": operation_id,
        "stage": prov_state["stage"],
        "publication": pub_record,
        "public_base_url": pub_base,
        "oauth_issuer": f"{pub_base}/oauth",
        "mcp_resource_url": f"{pub_base}/mcp",
        "resource_file": str(resource_file),
        "reloaded_services": reloaded,
    }


def revalidate_dots_oauth_ingress(
    instance: str,
    *,
    state_root: Optional[Path] = None,
    verify_transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Revalidate persisted Dots OAuth ingress binding, Ocliv ownership/runtime state, and public OAuth discovery (STS-R15-010).

    Never treats a nonempty environment variable alone as proof of usable OAuth ingress.
    """
    from .ingress_proxy import DOTS_UPSTREAM_OAUTH_PROXY_PORTS

    root = state_root or state_root_dir()
    pubs = load_ocliv_publications(root)
    pub_rec = pubs.get(instance)
    if isinstance(pub_rec, dict) and pub_rec.get("public_base_url"):
        pub_base = str(pub_rec["public_base_url"]).strip().rstrip("/")
        svc_name = str(pub_rec.get("service_name") or f"stratosphere-{instance}")
        ocliv_bin, ocliv_env, _ocliv_cfg_dir, _unit_prefix = stratosphere_ocliv_command_context(root)
        disc = discover_ingress_options(root)
        local_key_id = str(disc.get("ocliv", {}).get("key_id") or "").strip()
        if ocliv_bin and local_key_id:
            kind, payload = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
            if kind != "found":
                return {"qualified": False, "reason": f"ocliv_service_{kind}", "public_base_url": pub_base}
            ok_meta, code_meta, msg_meta = _validate_ocliv_publication_metadata(
                payload,
                svc_name=svc_name,
                proxy_port=int(pub_rec.get("port") or DOTS_UPSTREAM_OAUTH_PROXY_PORTS[instance]),
                local_key_id=local_key_id,
                require_origin_only=(pub_rec.get("protocol") != "mcp"),
                expected_protocol=str(pub_rec.get("protocol") or "mcp"),
                expected_auth_profile=pub_rec.get("auth_profile"),
                require_runtime_verified=True,
            )
            if not ok_meta:
                return {"qualified": False, "reason": code_meta, "error": msg_meta, "public_base_url": pub_base}
            if str(payload.get("publication_id") or "").strip() != str(pub_rec.get("publication_id") or "").strip():
                return {"qualified": False, "reason": "publication_id_mismatch", "public_base_url": pub_base}
        ver = verify_ocliv_upstream_oauth_publication(pub_base, transport=verify_transport)
        if not ver.get("verified"):
            return {
                "qualified": False,
                "reason": ver.get("error_code") or "public_oauth_discovery_failed",
                "public_base_url": pub_base,
                "checks": ver.get("checks", []),
            }
        return {"qualified": True, "public_base_url": pub_base, "publication": pub_rec}

    # Non-Ocliv custom HTTPS origin in service.env: still require live OAuth discovery verification!
    env = read_service_env(root)
    pub_host = env.get(DOTS_HOST_ENV_KEYS[instance], "").strip()
    if not pub_host or pub_host in ("127.0.0.1", "localhost"):
        return {"qualified": False, "reason": "ingress_not_configured", "public_base_url": ""}
    origin = pub_host.rstrip("/") if pub_host.startswith("https://") else f"https://{pub_host}"
    ver = verify_ocliv_upstream_oauth_publication(origin, transport=verify_transport)
    if not ver.get("verified"):
        return {
            "qualified": False,
            "reason": ver.get("error_code") or "public_oauth_discovery_failed",
            "public_base_url": origin,
            "checks": ver.get("checks", []),
        }
    return {"qualified": True, "public_base_url": origin, "publication": None}


def configure_ocliv_ingress(
    *,
    roles: Optional[tuple[str, ...]] = None,
    service_names: Optional[dict[str, str]] = None,
    proxy_port: int = 8798,
    state_root: Optional[Path] = None,
    allow_single_host_probe: bool = False,
) -> dict[str, Any]:
    """Provider-specific Ocliv publication management with strict validation and full rollback (UX-R4-001..004).

    Supported roles:
      - ("poke",): compatible with existing single-host Ocliv (/r/<pub_id>/v1/callbacks/poke/<id>/mcp).
      - ("spark",): requires origin-only HTTPS host for RFC 8414/9728 OAuth discovery.
      - ("dot-personal", "dot-business-1", "dot-business-2"): requires distinct origin-only HTTPS hosts.
      - None: defaults to all 4 origin-only roles ("callbacks", "dot-personal", "dot-business-1", "dot-business-2").
    """
    root = state_root or state_root_dir()
    ocliv_bin, ocliv_env, ocliv_cfg_dir, unit_prefix = stratosphere_ocliv_command_context(root)
    if not ocliv_bin:
        return {"ok": False, "error_code": "ocliv_missing", "error": "ocliv binary not found"}

    target_roles = tuple(roles) if roles else ("callbacks", "dot-personal", "dot-business-1", "dot-business-2")
    origin_only_roles = {"callbacks", "spark", "dot-personal", "dot-business-1", "dot-business-2"}
    needs_origin_only = any(r in origin_only_roles for r in target_roles)

    disc = discover_ingress_options(root)
    oc_meta = disc.get("ocliv", {})
    local_key_id = oc_meta.get("key_id")
    if needs_origin_only and oc_meta.get("observed_edge_mode") == "single-host" and not allow_single_host_probe:
        return {
            "ok": False,
            "error_code": "ocliv_single_host_edge",
            "relay": oc_meta.get("relay"),
            "device": oc_meta.get("device"),
            "error": (
                f"Ocliv relay {oc_meta.get('relay') or '(current relay)'} is in single-host edge mode "
                "(/r/<publication_id>/...). Requested origin-only roles "
                f"({', '.join(r for r in target_roles if r in origin_only_roles)}) require pure HTTPS origins. "
                "Note: Poke can be provisioned independently on single-host Ocliv via `stratosphere setup poke`."
            ),
        }

    default_names = {
        "poke": "stratosphere-poke",
        "callbacks": "stratosphere-callbacks",
        "spark": "stratosphere-callbacks",
        "dot-personal": "stratosphere-dot-personal",
        "dot-business-1": "stratosphere-dot-business-1",
        "dot-business-2": "stratosphere-dot-business-2",
    }
    names = {r: (service_names or {}).get(r, default_names[r]) for r in target_roles}

    local_snapshot = _snapshot_local_ingress_files(root)
    persisted_pubs = load_ocliv_publications(root)
    created_in_this_attempt: list[tuple[str, str]] = []
    verified_pubs: dict[str, dict[str, Any]] = dict(persisted_pubs)
    hosts: dict[str, str] = {}
    urls: dict[str, str] = {}

    affected_services: list[str] = []

    def _fail_with_rollback(code: str, msg: str, extra: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        rolled_back, unresolved_rec = _rollback_ocliv_publications(ocliv_bin, created_in_this_attempt, state_root=root, env=ocliv_env)
        restored_svcs = _restore_local_ingress_files(local_snapshot, services_to_reload=affected_services)
        out: dict[str, Any] = {
            "ok": False,
            "error_code": code,
            "error": msg,
            "rolled_back": rolled_back,
            "unresolved_reconciliation": unresolved_rec,
            "restored_services": restored_svcs,
        }
        if extra:
            out.update(extra)
        return out

    for role, svc_name in names.items():
        require_origin = role in origin_only_roles
        kind, payload = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
        if kind in ("query_failed", "malformed"):
            return _fail_with_rollback(f"ocliv_status_{kind}", str(payload))

        if kind == "found":
            existing = payload
            known = persisted_pubs.get(role) or {}
            pub_id = str(existing.get("publication_id") or "").strip()
            if not known or not pub_id or known.get("publication_id") != pub_id:
                return _fail_with_rollback(
                    "unrelated_ocliv_service_collision",
                    f"Existing Ocliv service '{svc_name}' is not owned by this Stratosphere installation (refusing to adopt or overwrite).",
                )
            ok_v, err_c, err_m = _validate_ocliv_publication_metadata(
                existing, svc_name=svc_name, proxy_port=proxy_port, local_key_id=local_key_id, require_origin_only=require_origin
            )
            if not ok_v:
                return _fail_with_rollback(err_c, err_m)
            info = existing
        else:
            # Confirmed not_found -> create new publication targeting 127.0.0.1:8798 ONLY
            hr = subprocess.run(
                [ocliv_bin, "host", "http", str(proxy_port), "--name", svc_name],
                capture_output=True,
                text=True,
                timeout=30,
                env=ocliv_env,
            )
            if hr.returncode != 0:
                return _fail_with_rollback(
                    "ocliv_host_failed",
                    f"ocliv host failed for {svc_name}: {(hr.stderr or hr.stdout).strip()}",
                )
            kind2, payload2 = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
            if kind2 != "found":
                created_in_this_attempt.append((svc_name, ""))
                return _fail_with_rollback(
                    f"ocliv_post_create_{kind2}",
                    f"Created Ocliv service '{svc_name}' but status check returned {kind2}: {payload2}",
                )
            info = payload2
            new_pub_id = str(info.get("publication_id") or "").strip()
            created_in_this_attempt.append((svc_name, new_pub_id))
            ok_v, err_c, err_m = _validate_ocliv_publication_metadata(
                info, svc_name=svc_name, proxy_port=proxy_port, local_key_id=local_key_id, require_origin_only=require_origin
            )
            if not ok_v:
                return _fail_with_rollback(err_c, err_m)

        pub_url = str(info["public_url"]).strip().rstrip("/")
        pub_id = str(info["publication_id"]).strip()
        lease_id = str(info.get("lease_id") or "").strip()
        parsed = urlsplit(pub_url)
        urls[role] = pub_url
        hosts[role] = (parsed.hostname or "").lower()
        verified_pubs[role] = {
            "service_name": svc_name,
            "publication_id": pub_id,
            "lease_id": lease_id,
            "public_url": pub_url,
            "hostname": hosts[role],
            "port": int(proxy_port),
            "protocol": "http",
            "key_id": str(info.get("authenticated_key_id") or local_key_id or ""),
        }
        # Persist newly created publication identity immediately (UX-R4-003)
        save_ocliv_publications(verified_pubs, root)

    # Apply provider-specific local config updates with full rollback on failure
    try:
        reloaded: dict[str, str] = {}
        if target_roles == ("poke",):
            affected_services = ["stratosphere.service", "stratosphere-ingress-proxy.service"]
            write_service_env_atomic(
                {
                    "STRATOSPHERE_POKE_CALLBACK_BASE_URL": urls["poke"],
                    "STRATOSPHERE_POKE_CALLBACK_HOST": hosts["poke"],
                },
                state_root=root,
            )
            reloaded = reload_systemd_services(affected_services)
        elif all(r in hosts for r in ("callbacks", "dot-personal", "dot-business-1", "dot-business-2")):
            affected_services = [
                "stratosphere.service",
                "stratosphere-ingress-proxy.service",
                "stratosphere-dot-personal.service",
                "stratosphere-dot-business-1.service",
                "stratosphere-dot-business-2.service",
            ]
            applied = apply_ingress_config(
                hosts["callbacks"],
                hosts["dot-personal"],
                hosts["dot-business-1"],
                hosts["dot-business-2"],
                state_root=root,
                reload_services=True,
            )
            reloaded = applied.get("reloaded_services", {})
        else:
            env_updates: dict[str, str] = {}
            svcs_to_reload = ["stratosphere.service", "stratosphere-ingress-proxy.service"]
            if "poke" in urls:
                env_updates["STRATOSPHERE_POKE_CALLBACK_BASE_URL"] = urls["poke"]
                env_updates["STRATOSPHERE_POKE_CALLBACK_HOST"] = hosts["poke"]
            if "spark" in hosts or "callbacks" in hosts:
                ch = hosts.get("callbacks") or hosts["spark"]
                env_updates["STRATOSPHERE_PUBLIC_BASE_URL"] = f"https://{ch}"
                env_updates["STRATOSPHERE_INGRESS_HOST"] = ch
            for inst in ALLOWED_DOTS_INSTANCES:
                if inst in hosts:
                    env_updates[DOTS_HOST_ENV_KEYS[inst]] = hosts[inst]
                    cfg_p = root / "dots-bridges" / inst / "bridge.toml"
                    if cfg_p.is_file():
                        update_bridge_toml_atomic(cfg_p, {"public_base_url": f"https://{hosts[inst]}"})
                        svcs_to_reload.append(f"stratosphere-{inst}.service")
            affected_services = list(svcs_to_reload)
            if env_updates:
                write_service_env_atomic(env_updates, state_root=root)
            sync_trusted_bridges_json(root)
            reloaded = reload_systemd_services(svcs_to_reload)

        failed_reloads = {k: v for k, v in reloaded.items() if isinstance(v, str) and v.startswith("error:")}
        if failed_reloads:
            return _fail_with_rollback("service_reload_failed", f"Failed to reload services: {failed_reloads}")
    except Exception as exc:
        return _fail_with_rollback("local_ingress_apply_failed", str(exc))

    return {
        "ok": True,
        "roles": list(target_roles),
        "urls": urls,
        "hosts": hosts,
        "publications": {r: verified_pubs[r] for r in target_roles},
        "created": [name for name, _pid in created_in_this_attempt],
        "reloaded_services": reloaded,
    }


def configure_cloudflared_tunnel(
    tunnel_id: str,
    tunnel_name: str,
    hosts: dict[str, str],
    *,
    route_dns: bool = False,
    install_service: bool = False,
    state_root: Optional[Path] = None,
) -> dict[str, Any]:
    """Generate dedicated Stratosphere cloudflared ingress config (preserving unrelated configs),
    optionally route DNS records and install/start stratosphere-cloudflared.service with rollback."""
    root = state_root or state_root_dir()
    cf_bin = shutil.which("cloudflared")
    if not cf_bin:
        return {"ok": False, "error_code": "cloudflared_missing", "error": "cloudflared binary not found"}

    cred_file = Path.home() / ".cloudflared" / f"{tunnel_id}.json"
    cfg_path = root / "cloudflared-stratosphere.yml"
    prev_content = cfg_path.read_text(encoding="utf-8") if cfg_path.is_file() else None

    cf_yaml = (
        "# Managed by Stratosphere setup ingress (points strictly to 127.0.0.1:8798)\n"
        f"tunnel: {tunnel_id}\n"
        f"credentials-file: {cred_file}\n\n"
        "ingress:\n"
        f"  - hostname: {hosts['callbacks']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-personal']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-business-1']}\n"
        "    service: http://127.0.0.1:8798\n"
        f"  - hostname: {hosts['dot-business-2']}\n"
        "    service: http://127.0.0.1:8798\n"
        "  - service: http_status:404\n"
    )
    cfg_path.write_text(cf_yaml, encoding="utf-8")
    os.chmod(cfg_path, 0o600)

    # Prevalidate ingress rules via `cloudflared tunnel ingress validate`
    val = subprocess.run([cf_bin, "tunnel", "--config", str(cfg_path), "ingress", "validate"], capture_output=True, text=True, timeout=15)
    if val.returncode != 0:
        if prev_content is not None:
            cfg_path.write_text(prev_content, encoding="utf-8")
        else:
            cfg_path.unlink(missing_ok=True)
        return {"ok": False, "error_code": "ingress_validation_failed", "error": (val.stderr or val.stdout or "validation failed").strip()}

    routed: list[str] = []
    if route_dns:
        for h in hosts.values():
            rr = subprocess.run([cf_bin, "tunnel", "route", "dns", "--overwrite-dns", tunnel_name, h], capture_output=True, text=True, timeout=20)
            if rr.returncode != 0:
                return {"ok": False, "error_code": "dns_route_failed", "error": f"Failed to route DNS for {h}: {(rr.stderr or rr.stdout).strip()}", "routed": routed}
            routed.append(h)

    svc_status = "skipped"
    if install_service and shutil.which("systemctl"):
        unit_dir = Path.home() / ".config" / "systemd" / "user"
        unit_dir.mkdir(parents=True, exist_ok=True)
        unit_path = unit_dir / "stratosphere-cloudflared.service"
        unit_path.write_text(
            "[Unit]\n"
            "Description=Stratosphere Restricted Cloudflare Tunnel (127.0.0.1:8798)\n"
            "After=stratosphere-ingress-proxy.service\n\n"
            "[Service]\n"
            "Type=simple\n"
            f"ExecStart={cf_bin} tunnel --config {cfg_path} run {tunnel_name}\n"
            "Restart=on-failure\n"
            "RestartSec=5\n\n"
            "[Install]\n"
            "WantedBy=default.target\n",
            encoding="utf-8",
        )
        subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, text=True)
        en = subprocess.run(["systemctl", "--user", "enable", "--now", "stratosphere-cloudflared.service"], capture_output=True, text=True)
        svc_status = "active" if en.returncode == 0 else f"error: {en.stderr.strip()}"

    return {"ok": True, "config_path": str(cfg_path), "routed_dns": routed, "service_status": svc_status}


def verify_ingress_reachability(
    hosts: dict[str, str],
    *,
    timeout: float = 8.0,
    transport: Optional[httpx.BaseTransport] = None,
    state_root: Optional[Path] = None,
) -> dict[str, Any]:
    """Verify HTTPS discovery with EXACT OAuth issuer/resource matching AND private-route 403 blocking.

    Persists a sanitized ingress qualification receipt (STS-UX-R2-001).
    """
    checks: list[dict[str, Any]] = []
    all_ok = True

    def _probe(
        url: str,
        expected_status: int,
        label: str,
        validator: Optional[Callable[[dict[str, Any]], tuple[bool, str]]] = None,
    ) -> None:
        nonlocal all_ok
        kwargs: dict[str, Any] = {"timeout": timeout, "follow_redirects": False, "trust_env": False}
        if transport is not None:
            kwargs["transport"] = transport
        try:
            with httpx.Client(**kwargs) as client:
                r = client.get(url)
            ok = r.status_code == expected_status
            detail = ""
            if ok and validator is not None:
                try:
                    data = r.json()
                    if not isinstance(data, dict):
                        ok, detail = False, "expected JSON object"
                    else:
                        ok, detail = validator(data)
                except Exception as exc:
                    ok, detail = False, f"invalid JSON: {exc}"
            rec: dict[str, Any] = {"label": label, "url": url, "status": r.status_code, "expected": expected_status, "ok": ok}
            if detail:
                rec["detail"] = detail
            checks.append(rec)
            if not ok:
                all_ok = False
        except Exception as exc:
            checks.append({"label": label, "url": url, "status": None, "expected": expected_status, "ok": False, "error": str(exc)})
            all_ok = False

    cb = hosts["callbacks"]
    expected_cb_origin = f"https://{cb}"
    _probe(
        f"{expected_cb_origin}/.well-known/oauth-protected-resource",
        200,
        "callbacks_protected_resource",
        lambda d: (
            isinstance(d.get("authorization_servers"), list)
            and expected_cb_origin in [str(x).rstrip("/") for x in d["authorization_servers"]],
            f"expected authorization_servers to contain {expected_cb_origin}, got {d.get('authorization_servers')}",
        ),
    )
    _probe(
        f"{expected_cb_origin}/.well-known/oauth-authorization-server",
        200,
        "callbacks_auth_server",
        lambda d: (
            str(d.get("issuer") or "").rstrip("/") == expected_cb_origin,
            f"expected issuer {expected_cb_origin}, got {d.get('issuer')}",
        ),
    )
    _probe(f"{expected_cb_origin}/v1/accounts", 403, "callbacks_private_accounts_blocked")
    _probe(f"{expected_cb_origin}/v1/agents", 403, "callbacks_private_agents_blocked")
    _probe(f"{expected_cb_origin}/v1/operations/unresolved", 403, "callbacks_private_ops_blocked")

    for inst in ALLOWED_DOTS_INSTANCES:
        dh = hosts[inst]
        expected_dot_origin = f"https://{dh}"
        expected_dot_resource = f"{expected_dot_origin}/mcp"
        _probe(
            f"{expected_dot_origin}/.well-known/oauth-authorization-server",
            200,
            f"{inst}_auth_server",
            lambda d, exp=expected_dot_origin: (
                str(d.get("issuer") or "").rstrip("/") == exp,
                f"expected issuer {exp}, got {d.get('issuer')}",
            ),
        )
        _probe(
            f"{expected_dot_origin}/.well-known/oauth-protected-resource/mcp",
            200,
            f"{inst}_protected_resource",
            lambda d, exp=expected_dot_resource: (
                str(d.get("resource") or "").rstrip("/") == exp,
                f"expected resource {exp}, got {d.get('resource')}",
            ),
        )
        _probe(f"{expected_dot_origin}/api/subscriptions", 403, f"{inst}_private_api_blocked")

    receipt = {
        "verified": all_ok,
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "hosts": dict(hosts),
        "checks": checks,
    }
    if state_root is not None:
        state_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        rp = state_root / "ingress_receipt.json"
        rp.write_text(json.dumps(receipt, indent=2), encoding="utf-8")
        os.chmod(rp, 0o600)
    return receipt


# --- Dots Bridge local helpers ---

def load_dots_bridge_config(instance: str, state_root: Optional[Path] = None) -> dict[str, Any]:
    if instance not in ALLOWED_DOTS_INSTANCES:
        raise ValueError(f"Unsupported Dots bridge instance '{instance}'. Expected one of: {', '.join(ALLOWED_DOTS_INSTANCES)}")
    root = state_root or state_root_dir()
    cfg_path = root / "dots-bridges" / instance / "bridge.toml"
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Bridge config not found: {cfg_path}")
    with cfg_path.open("rb") as fh:
        cfg = tomllib.load(fh)
    cfg["_config_path"] = str(cfg_path)
    return cfg


CHATGPT_STABLE_OAUTH_REDIRECT_URI = "https://chatgpt.com/connector_platform_oauth_redirect"


def validate_dots_redirect_uri(uri: str) -> tuple[bool, str]:
    """Validate an exact OAuth Redirect URI for Dots Bridge (no blanks, wildcards, or fragments)."""
    raw = (uri or "").strip()
    if not raw:
        return False, "OAuth Redirect URI is required before ChatGPT OAuth authorization can succeed."
    if any(ch.isspace() for ch in raw):
        return False, "OAuth Redirect URI must not contain whitespace."
    if "*" in raw:
        return False, "Wildcard OAuth Redirect URIs are not permitted; paste the exact URI shown by ChatGPT."
    parsed = urlsplit(raw)
    if parsed.scheme != "https" or not parsed.hostname:
        return False, "OAuth Redirect URI must be a valid https:// URL with a hostname."
    if parsed.fragment:
        return False, "OAuth Redirect URI must not contain a URL fragment (#...)."
    return True, raw


def verify_dots_bridge_oauth_client(
    instance: str,
    *,
    state_root: Optional[Path] = None,
    transport: Optional[httpx.BaseTransport] = None,
    public_base_url: Optional[str] = None,
) -> dict[str, Any]:
    """Verify the running Dots Bridge recognizes its configured client_id and redirect_uri (read-only, no DB writes).

    Probes the local bridge's `/authorize` (or `/oauth/authorize`) endpoint without `code_challenge` so
    `get_client(client_id)` executes without creating an `oauth_pending` row.
    """
    from urllib.parse import urlencode

    cfg = load_dots_bridge_config(instance, state_root=state_root)
    client_id = str(cfg.get("client_id") or "dots-bridge").strip()
    redirect_uri = str(cfg.get("redirect_uri") or "").strip()
    ok_uri, uri_msg = validate_dots_redirect_uri(redirect_uri)
    if not ok_uri:
        return {"ok": False, "error_code": "redirect_uri_missing", "error": uri_msg}

    port = int(cfg.get("port", 0))
    if not (1 <= port <= 65535):
        return {"ok": False, "error_code": "invalid_bridge_port", "error": f"Invalid bridge port in {cfg['_config_path']}"}

    pub = (public_base_url or str(cfg.get("public_base_url") or "")).strip().rstrip("/")
    parsed_pub = urlsplit(pub) if pub.startswith("https://") else None
    auth_path = "/oauth/authorize" if (parsed_pub and "/r/" in parsed_pub.path) else "/authorize"
    headers: dict[str, str] = {}
    if parsed_pub and parsed_pub.netloc:
        headers["Host"] = parsed_pub.netloc
        headers["X-Forwarded-Proto"] = "https"

    qs = urlencode({"client_id": client_id, "redirect_uri": redirect_uri, "response_type": "code"})
    kwargs: dict[str, Any] = {
        "base_url": f"http://127.0.0.1:{port}",
        "timeout": 8.0,
        "trust_env": False,
        "follow_redirects": False,
    }
    if transport is not None:
        kwargs["transport"] = transport

    last_err = ""
    for _attempt in range(6):
        try:
            with httpx.Client(**kwargs) as client:
                r = client.get(f"{auth_path}?{qs}", headers=headers)
            body_low = (r.text or "").lower()
            if "not found" in body_low and "client id" in body_low:
                return {
                    "ok": False,
                    "error_code": "dots_oauth_client_not_found",
                    "error": f"Dots Bridge rejected client_id '{client_id}' as not found (redirect_uri not active).",
                }
            if "configure the callback uri first" in body_low or "unregistered client" in body_low or "invalid redirect" in body_low:
                return {
                    "ok": False,
                    "error_code": "dots_oauth_redirect_mismatch",
                    "error": f"Dots Bridge rejected redirect_uri '{redirect_uri}': {(r.text or '').strip()[:240]}",
                }
            if r.status_code in (200, 302, 303, 400):
                # Also verify RFC 9207 issuer identification when using ChatGPT's stable redirect URI
                rfc9207_supported = None
                try:
                    with httpx.Client(**kwargs) as client:
                        mr = client.get("/.well-known/oauth-authorization-server", headers=headers)
                    if mr.status_code == 200:
                        mdoc = mr.json()
                        rfc9207_supported = bool(mdoc.get("authorization_response_iss_parameter_supported"))
                except Exception:
                    pass
                if redirect_uri == CHATGPT_STABLE_OAUTH_REDIRECT_URI and rfc9207_supported is False:
                    return {
                        "ok": False,
                        "error_code": "dots_rfc9207_unsupported",
                        "error": (
                            "Dots Bridge does not advertise RFC 9207 `authorization_response_iss_parameter_supported: true`, "
                            "which is required for ChatGPT's stable redirect URI."
                        ),
                    }
                return {
                    "ok": True,
                    "client_id": client_id,
                    "redirect_uri": redirect_uri,
                    "status_code": r.status_code,
                    "rfc9207_iss_supported": rfc9207_supported,
                }
            last_err = f"HTTP {r.status_code}: {(r.text or '').strip()[:200]}"
        except Exception as exc:
            last_err = str(exc)
        if transport is not None:
            break
        time.sleep(0.5)
    return {
        "ok": False,
        "error_code": "dots_oauth_client_verify_failed",
        "error": f"Could not verify Dots Bridge OAuth client readiness on 127.0.0.1:{port}: {last_err}",
    }


def set_dots_bridge_redirect_uri(
    instance: str,
    redirect_uri: str,
    *,
    state_root: Optional[Path] = None,
    public_base_url: Optional[str] = None,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Explicitly register an exact OAuth Redirect URI (stable or connection-specific) on a Dots Bridge.

    Preserves strict exact-match validation, reloads ONLY the affected bridge service, and never modifies Ocliv.
    """
    root = state_root or state_root_dir()
    ok_uri, uri_detail = validate_dots_redirect_uri(redirect_uri)
    if not ok_uri:
        return {"ok": False, "error_code": "redirect_uri_invalid", "error": uri_detail}
    cfg = load_dots_bridge_config(instance, state_root=root)
    cur_redir = str(cfg.get("redirect_uri") or "").strip()
    changed = uri_detail != cur_redir
    if changed:
        update_bridge_toml_atomic(Path(cfg["_config_path"]), {"redirect_uri": uri_detail})
        sync_trusted_bridges_json(root)
        reload_res = reload_systemd_services([f"stratosphere-{instance}.service"])
        bad_reload = {k: v for k, v in reload_res.items() if isinstance(v, str) and v.startswith("error:")}
        if bad_reload:
            return {
                "ok": False,
                "error_code": "bridge_reload_failed",
                "error": f"Failed to reload stratosphere-{instance}.service: {bad_reload}",
            }
    ver = verify_dots_bridge_oauth_client(
        instance,
        state_root=root,
        public_base_url=public_base_url,
        transport=transport,
    )
    if not ver.get("ok"):
        return ver
    return {
        "ok": True,
        "changed": changed,
        "redirect_uri": uri_detail,
        "client_id": ver.get("client_id", cfg.get("client_id", "dots-bridge")),
        "rfc9207_iss_supported": ver.get("rfc9207_iss_supported"),
    }


def ensure_dots_bridge_stable_redirect_uri(
    instance: str,
    *,
    state_root: Optional[Path] = None,
    public_base_url: Optional[str] = None,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Auto-configure ChatGPT's RFC 9207 stable redirect URI on a Dots Bridge when unset, reload ONLY that bridge, and verify."""
    root = state_root or state_root_dir()
    cfg = load_dots_bridge_config(instance, state_root=root)
    cur_redir = str(cfg.get("redirect_uri") or "").strip()
    changed = False
    if not cur_redir:
        update_bridge_toml_atomic(Path(cfg["_config_path"]), {"redirect_uri": CHATGPT_STABLE_OAUTH_REDIRECT_URI})
        sync_trusted_bridges_json(root)
        reload_res = reload_systemd_services([f"stratosphere-{instance}.service"])
        bad_reload = {k: v for k, v in reload_res.items() if isinstance(v, str) and v.startswith("error:")}
        if bad_reload:
            return {
                "ok": False,
                "error_code": "bridge_reload_failed",
                "error": f"Failed to reload stratosphere-{instance}.service: {bad_reload}",
            }
        changed = True
        cur_redir = CHATGPT_STABLE_OAUTH_REDIRECT_URI
    ver = verify_dots_bridge_oauth_client(
        instance,
        state_root=root,
        public_base_url=public_base_url,
        transport=transport,
    )
    if not ver.get("ok"):
        return ver
    return {
        "ok": True,
        "changed": changed,
        "redirect_uri": cur_redir,
        "client_id": ver.get("client_id", cfg.get("client_id", "dots-bridge")),
        "rfc9207_iss_supported": ver.get("rfc9207_iss_supported"),
    }


def has_dots_bridge_oauth_grant(instance: str, *, state_root: Optional[Path] = None) -> bool:
    """Return True iff the Dots Bridge SQLite database has at least one active (non-revoked) OAuth grant."""
    import sqlite3 as _sqlite3

    try:
        cfg = load_dots_bridge_config(instance, state_root=state_root)
    except Exception:
        return False
    db_rel = str(cfg.get("db_path") or "data/bridge.sqlite3").strip()
    cfg_path = Path(cfg["_config_path"])
    db_path = Path(db_rel) if os.path.isabs(db_rel) else (cfg_path.parent / db_rel)
    if not db_path.is_file() or db_path.is_symlink():
        return False
    try:
        conn = _sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=3.0)
        try:
            cols = {row[1] for row in conn.execute("PRAGMA table_info(oauth_grants)").fetchall()}
            if not cols:
                return False
            if "revoked_at" in cols:
                row = conn.execute("SELECT 1 FROM oauth_grants WHERE revoked_at IS NULL LIMIT 1").fetchone()
            else:
                row = conn.execute("SELECT 1 FROM oauth_grants LIMIT 1").fetchone()
            return row is not None
        finally:
            conn.close()
    except Exception:
        return False


def list_dots_subscriptions(
    instance: str,
    *,
    state_root: Optional[Path] = None,
    transport: Optional[httpx.BaseTransport] = None,
) -> list[dict[str, Any]]:
    cfg = load_dots_bridge_config(instance, state_root=state_root)
    port = int(cfg.get("port", 0))
    api_key = str(cfg.get("api_key") or "").strip()
    if not (1 <= port <= 65535) or not api_key:
        raise ValueError(f"Invalid bridge port or missing api_key in {cfg['_config_path']}")
    kwargs: dict[str, Any] = {
        "base_url": f"http://127.0.0.1:{port}",
        "timeout": 10.0,
        "trust_env": False,
        "follow_redirects": False,
    }
    if transport is not None:
        kwargs["transport"] = transport
    with httpx.Client(**kwargs) as client:
        r = client.get("/api/subscriptions", headers={"Authorization": f"Bearer {api_key}"})
        r.raise_for_status()
        return r.json().get("subscriptions", [])


async def enroll_dot_from_bridge(
    reg: Registry,
    creds: CredentialStore,
    instance: str,
    *,
    alias: Optional[str] = None,
    subscription_id: Optional[str] = None,
    channel: Optional[str] = None,
    state_root: Optional[Path] = None,
    transport: Optional[httpx.BaseTransport] = None,
) -> dict[str, Any]:
    """Reusable Dots enrollment from bridge.toml + authenticated /api/subscriptions discovery."""
    if instance not in ALLOWED_DOTS_INSTANCES:
        return {"ok": False, "error_code": "invalid_dots_instance", "error": f"Unsupported Dots instance '{instance}'"}
    try:
        cfg = load_dots_bridge_config(instance, state_root=state_root)
    except FileNotFoundError as exc:
        return {"ok": False, "error_code": "bridge_config_missing", "error": str(exc)}

    port = int(cfg.get("port", 0))
    api_key = str(cfg.get("api_key") or "").strip()
    if not (1 <= port <= 65535):
        return {"ok": False, "error_code": "invalid_bridge_port", "error": f"Invalid port '{port}'"}
    if not api_key:
        return {"ok": False, "error_code": "missing_bridge_api_key", "error": "Missing api_key in bridge.toml"}

    bridge_url = f"http://127.0.0.1:{port}"
    try:
        subs = list_dots_subscriptions(instance, state_root=state_root, transport=transport)
    except Exception as exc:
        return {"ok": False, "error_code": "bridge_unreachable", "error": f"Failed to query {bridge_url}/api/subscriptions: {exc}"}

    if not subs:
        return {
            "ok": False,
            "error_code": "no_paired_subscription",
            "error": f"No paired OpenAI Dot subscriptions on {instance} ({bridge_url}). Pair this Dot and send the subscription prompt first.",
        }

    matched_sub = None
    if subscription_id:
        for s in subs:
            sid = str(s.get("id") or s.get("subscription_id") or "").strip()
            if sid == subscription_id:
                matched_sub = s
                break
        if matched_sub is None:
            return {"ok": False, "error_code": "subscription_not_found", "error": f"Subscription '{subscription_id}' not found on {instance}"}
    else:
        if len(subs) > 1:
            ids = [str(s.get("id") or s.get("subscription_id") or "") for s in subs]
            return {
                "ok": False,
                "error_code": "multiple_subscriptions",
                "subscriptions": ids,
                "error": f"Multiple subscriptions found on {instance}: {ids}.",
            }
        matched_sub = subs[0]

    chosen_sub = str(matched_sub.get("id") or matched_sub.get("subscription_id") or "").strip()
    discovered_channel = str(matched_sub.get("channel") or "default").strip()
    chosen_channel = channel.strip() if channel else discovered_channel

    # Reuse existing matching enrollment rather than duplicating
    binding_id = f"dots:{bridge_url}|{chosen_sub}"
    existing = reg.get_account_by_binding(binding_id)
    if existing is not None:
        return {
            "ok": True,
            "reused": True,
            "account_id": existing.account_id,
            "alias": existing.alias,
            "verified": existing.verification_status in {VerificationState.SUBSCRIPTION_VERIFIED.value, VerificationState.AGENT_RESPONSE_VERIFIED.value},
            "subscription_id": chosen_sub,
            "channel": chosen_channel,
        }

    adapter = build_adapters(reg, creds)["openai-dots"]
    req = AuthRequest(
        provider=Provider.OPENAI_DOTS,
        alias=alias or instance,
        credentials={
            "bridge_url": bridge_url,
            "bridge_api_key": api_key,
            "consumer_id": f"stratosphere-{instance}",
            "subscription_id": chosen_sub,
            "channel": chosen_channel,
        },
    )
    res: AuthResult = await adapter.authenticate(req)
    return {
        "ok": res.success,
        "reused": False,
        "account_id": res.account_id,
        "alias": alias or instance,
        "verified": res.verified,
        "subscription_id": chosen_sub,
        "channel": chosen_channel,
        "auth_result": res,
        "error_code": res.error_code,
        "error": res.error,
    }


# --- Provisioning helpers (Spark & Poke) ---

DEFAULT_GOOGLE_SPARK_REDIRECT_URIS: tuple[str, ...] = (
    "https://vertexaisearch.cloud.google.com/oauth-redirect",
    "https://gemini.google.com/oauth/callback",
)


def provision_spark_static_oauth_client(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    *,
    redirect_uris: Optional[list[str]] = None,
    rotate: bool = False,
    state_root: Optional[Path] = None,
) -> dict[str, Any]:
    """Provision an account-specific static confidential OAuth client for Gemini Developer Mode.

    - Stores ONLY SHA-256(client_secret) in SQLite `oauth_clients` (`token_endpoint_auth_method='client_secret_post'`).
    - Stores the operator-retrievable `client_id` / `client_secret` in encrypted `CredentialStore`.
    - Enforces exact HTTPS redirect URIs (no wildcards) and mandatory PKCE + secret validation at `/oauth/token`.
    """
    acc = reg.get_account(account_id)
    if acc is None or acc.provider != Provider.GEMINI_SPARK:
        raise ValueError(f"Spark account not found: {account_id}")
    cred_ref = acc.credential_ref or f"spark:{account_id}"
    cur_cred = creds.get(cred_ref) if acc.credential_ref else None
    cur_dict = dict(cur_cred) if isinstance(cur_cred, dict) else {}

    eff_uris = [u.strip() for u in (redirect_uris or list(DEFAULT_GOOGLE_SPARK_REDIRECT_URIS)) if u and u.strip()]
    for u in eff_uris:
        ok_u, u_err = validate_dots_redirect_uri(u)
        if not ok_u:
            raise ValueError(f"Invalid Spark redirect URI {u!r}: {u_err}")

    existing_cid = str(cur_dict.get("static_oauth_client_id") or "").strip()
    existing_csec = str(cur_dict.get("static_oauth_client_secret") or "").strip()
    if existing_cid and existing_csec and not rotate:
        cli = reg.get_oauth_client(existing_cid)
        if cli is not None and cli.get("client_secret_hash"):
            if redirect_uris is not None:
                merged = list(dict.fromkeys(list(cli.get("redirect_uris") or []) + eff_uris))
                reg._conn.execute(
                    "UPDATE oauth_clients SET redirect_uris=? WHERE client_id=?",
                    (json.dumps(merged), existing_cid),
                )
                reg._conn.commit()
                eff_uris = merged
            else:
                eff_uris = list(cli.get("redirect_uris") or eff_uris)
            return {
                "account_id": account_id,
                "alias": acc.alias or account_id,
                "client_id": existing_cid,
                "client_secret": existing_csec,
                "redirect_uris": eff_uris,
                "token_endpoint_auth_method": cli.get("token_endpoint_auth_method", "client_secret_post"),
                "rotated": False,
            }

    client_id = f"spark-static-{secrets.token_urlsafe(12)}"
    client_secret = f"spark-cs-{secrets.token_urlsafe(32)}"
    secret_hash = hashlib.sha256(client_secret.encode("utf-8")).hexdigest()
    ok = reg.register_oauth_client(
        client_id,
        f"gemini-spark-{acc.alias or account_id}",
        eff_uris,
        max_clients=200,
        token_endpoint_auth_method="client_secret_post",
        client_secret_hash=secret_hash,
    )
    if not ok:
        raise RuntimeError("Failed to register static Spark OAuth client (client limit reached)")
    cur_dict["static_oauth_client_id"] = client_id
    cur_dict["static_oauth_client_secret"] = client_secret
    creds.put(cred_ref, cur_dict)
    return {
        "account_id": account_id,
        "alias": acc.alias or account_id,
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uris": eff_uris,
        "token_endpoint_auth_method": "client_secret_post",
        "rotated": True,
    }


def provision_spark_approval_code(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    *,
    rotate: bool = False,
    public_base_url: Optional[str] = None,
    state_root: Optional[Path] = None,
) -> dict[str, Any]:
    """Single authoritative Spark approval-code lifecycle (STS-R15-016).

    The registry's `oauth_approval_codes` hash is the sole authority.
    - When `rotate=False`, NEVER overwrites an existing registry hash with a stale/consumed
      CredentialStore plaintext copy. If CredentialStore's copy no longer matches the registry
      hash (e.g. after consent consumption or crash), rotates cleanly to a fresh code.
    - When `rotate=True` (explicit reconnect), revokes prior OAuth tokens/codes for this account,
      invalidates stale OAuth qualification evidence, and mints a fresh approval code.
    """
    acc = reg.get_account(account_id)
    if not acc or acc.provider != Provider.GEMINI_SPARK or not acc.credential_ref:
        raise ValueError(f"Unknown Gemini Spark account: {account_id}")
    cred = creds.get(acc.credential_ref) or {}
    cached_code = cred.get("oauth_approval_code")
    auth_hash = reg.get_oauth_approval_code_hash(account_id)

    rotated = False
    code: str
    if rotate:
        # Reconnect: revoke stale grants for this account ONLY and invalidate stale OAuth qualification evidence
        reg.revoke_oauth_for_account(account_id, time.time())
        ev = reg.get_verification_evidence(account_id) or {}
        if isinstance(ev, dict):
            ev_clean = dict(ev)
            ev_clean["oauth_reauthorization_required"] = True
            ev_clean["oauth_reauthorized_at"] = None
            reg.update_account_verification(account_id, VerificationState.CONFIGURED.value, evidence=ev_clean)
        code = secrets.token_urlsafe(24)
        reg.set_oauth_approval_code(account_id, code)
        creds.put(acc.credential_ref, {**cred, "oauth_approval_code": code})
        rotated = True
    elif auth_hash is not None:
        # Registry is authoritative: check if CredentialStore plaintext matches authoritative hash
        if isinstance(cached_code, str) and cached_code and hashlib.sha256(cached_code.encode("utf-8")).hexdigest() == auth_hash:
            code = cached_code
        else:
            # Consumed/rotated in registry or missing cache: NEVER restore stale cached code into registry!
            code = secrets.token_urlsafe(24)
            reg.set_oauth_approval_code(account_id, code)
            creds.put(acc.credential_ref, {**cred, "oauth_approval_code": code})
            rotated = True
    else:
        # Initial provisioning before registry has a hash
        code = cached_code if (isinstance(cached_code, str) and cached_code) else secrets.token_urlsafe(24)
        reg.set_oauth_approval_code(account_id, code)
        if code != cached_code:
            creds.put(acc.credential_ref, {**cred, "oauth_approval_code": code})
            rotated = True

    # Prefer dedicated per-account Ocliv upstream-oauth publication URL if configured
    root = state_root or state_root_dir()
    pubs = load_ocliv_publications(root)
    pub_rec = None
    for role_k, rec in pubs.items():
        if isinstance(rec, dict) and (rec.get("account_id") == account_id or role_k == f"spark:{acc.alias}"):
            if rec.get("public_base_url"):
                pub_rec = rec
                break
    if pub_rec and not public_base_url:
        pub_base = str(pub_rec["public_base_url"]).rstrip("/")
        return {
            "account_id": account_id,
            "alias": acc.alias,
            "rotated": rotated,
            "oauth_approval_code": code,
            "mcp_url": f"{pub_base}/mcp",
            "authorize_url": f"{pub_base}/oauth/authorize",
            "oauth_issuer": f"{pub_base}/oauth",
            "publication_id": pub_rec.get("publication_id"),
            "local_ingress_port": pub_rec.get("port"),
        }
    env_origin = read_service_env(state_root).get("STRATOSPHERE_PUBLIC_BASE_URL")
    origin = (public_base_url or env_origin or os.environ.get("STRATOSPHERE_PUBLIC_BASE_URL") or "https://<your-authorized-origin>").rstrip("/")
    return {
        "account_id": account_id,
        "alias": acc.alias,
        "rotated": rotated,
        "oauth_approval_code": code,
        "mcp_url": f"{origin}/v1/callbacks/spark/{account_id}/mcp",
        "authorize_url": f"{origin}/v1/oauth/spark/authorize",
    }


def provision_poke_callback_info(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    *,
    rotate: bool = False,
    public_base_url: Optional[str] = None,
) -> dict[str, Any]:
    acc = reg.get_account(account_id)
    if not acc or acc.provider != Provider.POKE or not acc.credential_ref:
        raise ValueError(f"Unknown Poke account: {account_id}")
    cred = creds.get(acc.credential_ref) or {}
    token = cred.get("callback_token")
    rotated = False
    if rotate or not token:
        token = secrets.token_urlsafe(32)
        creds.put(acc.credential_ref, {**cred, "callback_enabled": True, "callback_token": token})
        rotated = True
    env_cfg = read_service_env()
    poke_base = (
        public_base_url
        or os.environ.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL")
        or env_cfg.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL")
        or os.environ.get("STRATOSPHERE_PUBLIC_BASE_URL")
        or env_cfg.get("STRATOSPHERE_PUBLIC_BASE_URL")
        or "https://<your-authorized-origin>"
    ).rstrip("/")
    return {
        "account_id": account_id,
        "alias": acc.alias,
        "rotated": rotated,
        "callback_enabled": bool(cred.get("callback_enabled", True) or rotated),
        "callback_token": token,
        "callback_mcp_url": f"{poke_base}/v1/callbacks/poke/{account_id}/mcp",
    }


# --- Shared Beeper helpers (STS-UX-008) ---

def get_shared_beeper_token(creds: CredentialStore) -> Optional[str]:
    rec = creds.get(SHARED_BEEPER_CRED_REF) or {}
    tok = rec.get("beeper_token")
    return str(tok).strip() if isinstance(tok, str) and tok.strip() else None


def save_shared_beeper_token(creds: CredentialStore, token: str, base_url: str = DEFAULT_BEEPER_URL) -> None:
    creds.put(SHARED_BEEPER_CRED_REF, {"beeper_token": token.strip(), "base_url": base_url.rstrip("/")})


def replace_shared_beeper_token(reg: Registry, creds: CredentialStore, new_token: str, base_url: str = DEFAULT_BEEPER_URL) -> list[str]:
    """Update shared Beeper token and propagate safely to existing dependent Hark/Instinct enrollments (STS-UX-R2-006)."""
    save_shared_beeper_token(creds, new_token, base_url=base_url)
    updated: list[str] = []
    for prov in (Provider.HARK, Provider.INSTINCT):
        for acc in reg.list_accounts(prov):
            if not acc.credential_ref:
                continue
            rec = creds.get(acc.credential_ref)
            if isinstance(rec, dict) and "beeper_token" in rec:
                creds.put(acc.credential_ref, {**rec, "beeper_token": new_token.strip(), "beeper_url": base_url.rstrip("/")})
                updated.append(acc.account_id)
    return updated


def disconnect_account(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    *,
    state_root: Optional[Path] = None,
) -> dict[str, Any]:
    """Explicitly disconnect a local account binding with full Spark publication cleanup lifecycle (STS-R15-014).

    For Gemini Spark:
    1. Revoke account-specific OAuth tokens, codes, consents, and approval codes.
    2. Reconcile and remove the exact owned external Ocliv publication BEFORE deleting ownership metadata.
    3. Remove account-specific probe drop-in and probe env.
    4. Release local listener port reservation and remove from `ocliv_publications.json` only after
       confirmed cleanup (persisting unresolved cleanup records if external removal fails).
    5. Reload `stratosphere-ingress-proxy.service` to disable the account-specific listener.
    6. Finalize local credential & account removal without affecting other Spark accounts.
    """
    acc = reg.get_account(account_id)
    if acc is None:
        raise TargetNotFoundError(account_id)
    now_ts = datetime.now(timezone.utc).timestamp()
    root = state_root or state_root_dir()
    transport_mode = None
    if acc.credential_ref:
        c = creds.get(acc.credential_ref)
        if isinstance(c, dict):
            transport_mode = c.get("transport_mode")

    removed_publications: list[str] = []
    unresolved_cleanup: list[dict[str, Any]] = []
    released_ports: list[str] = []

    if acc.provider == Provider.GEMINI_SPARK:
        # Step 1: Revoke account-specific authorization immediately
        reg.revoke_oauth_for_account(account_id, now_ts)

        pubs = load_ocliv_publications(root)
        owned_roles = [
            rk
            for rk, rec in pubs.items()
            if isinstance(rec, dict) and (rec.get("account_id") == account_id or (acc.alias and rk == f"spark:{acc.alias}"))
        ]
        # Also check port reservations for provisional roles
        reservations = load_port_reservations(root)
        reserved_roles = [
            rk
            for rk, rec in reservations.items()
            if isinstance(rec, dict) and (rec.get("account_id") == account_id or (acc.alias and rk == f"spark:{acc.alias}"))
        ]
        all_roles = list(dict.fromkeys(owned_roles + reserved_roles))

        ocliv_bin, ocliv_env, ocliv_cfg_dir, unit_prefix = stratosphere_ocliv_command_context(root)
        disc = discover_ingress_options(root) if ocliv_bin else {}
        local_key_id = str(disc.get("ocliv", {}).get("key_id") or "").strip()
        pubs_changed = False

        for rk in all_roles:
            rec = pubs.get(rk) if isinstance(pubs.get(rk), dict) else {}
            svc_name = str(rec.get("service_name") or f"stratosphere-{rk.replace(':', '-')}")
            expected_pub_id = str(rec.get("publication_id") or "").strip()
            external_cleaned = True

            if rec and expected_pub_id:
                if not ocliv_bin:
                    external_cleaned = False
                    entry = {
                        "role": rk,
                        "account_id": account_id,
                        "service_name": svc_name,
                        "expected_publication_id": expected_pub_id,
                        "reason": "ocliv_binary_missing_during_disconnect",
                        "recorded_at": datetime.now(timezone.utc).isoformat(),
                    }
                    unresolved_cleanup.append(entry)
                    _record_ocliv_reconciliation(root, entry)
                else:
                    kind, info = _inspect_ocliv_service(ocliv_bin, svc_name, env=ocliv_env) if ocliv_env is not None else _inspect_ocliv_service(ocliv_bin, svc_name)
                    if kind == "not_found":
                        external_cleaned = True
                    elif kind == "found":
                        actual_pub_id = str(info.get("publication_id") or "").strip()
                        actual_key = str(info.get("authenticated_key_id") or "").strip()
                        if actual_pub_id != expected_pub_id or (local_key_id and actual_key and actual_key != local_key_id):
                            external_cleaned = False
                            entry = {
                                "role": rk,
                                "account_id": account_id,
                                "service_name": svc_name,
                                "expected_publication_id": expected_pub_id,
                                "observed_publication_id": actual_pub_id,
                                "reason": "publication_identity_mismatch_during_disconnect",
                                "recorded_at": datetime.now(timezone.utc).isoformat(),
                            }
                            unresolved_cleanup.append(entry)
                            _record_ocliv_reconciliation(root, entry)
                        else:
                            try:
                                rr = subprocess.run([ocliv_bin, "remove", svc_name, "--yes"], capture_output=True, text=True, timeout=20, env=ocliv_env)
                                if rr.returncode == 0:
                                    removed_publications.append(svc_name)
                                    external_cleaned = True
                                else:
                                    external_cleaned = False
                                    entry = {
                                        "role": rk,
                                        "account_id": account_id,
                                        "service_name": svc_name,
                                        "expected_publication_id": expected_pub_id,
                                        "reason": "ocliv_remove_failed_during_disconnect",
                                        "exit_code": rr.returncode,
                                        "detail": (rr.stderr or rr.stdout or "").strip()[:300],
                                        "recorded_at": datetime.now(timezone.utc).isoformat(),
                                    }
                                    unresolved_cleanup.append(entry)
                                    _record_ocliv_reconciliation(root, entry)
                            except Exception as exc:
                                external_cleaned = False
                                entry = {
                                    "role": rk,
                                    "account_id": account_id,
                                    "service_name": svc_name,
                                    "expected_publication_id": expected_pub_id,
                                    "reason": "ocliv_remove_exception_during_disconnect",
                                    "detail": str(exc)[:300],
                                    "recorded_at": datetime.now(timezone.utc).isoformat(),
                                }
                                unresolved_cleanup.append(entry)
                                _record_ocliv_reconciliation(root, entry)
                    else:
                        external_cleaned = False
                        entry = {
                            "role": rk,
                            "account_id": account_id,
                            "service_name": svc_name,
                            "expected_publication_id": expected_pub_id,
                            "reason": f"ocliv_status_{kind}_during_disconnect",
                            "detail": str(info)[:300],
                            "recorded_at": datetime.now(timezone.utc).isoformat(),
                        }
                        unresolved_cleanup.append(entry)
                        _record_ocliv_reconciliation(root, entry)

            # Remove probe drop-in and local probe env regardless so local listener stops serving probes
            try:
                _remove_ocliv_probe_dropin(svc_name, ocliv_cfg_dir=ocliv_cfg_dir, unit_prefix=unit_prefix)
            except Exception:
                pass
            try:
                _remove_local_probe_env(rk, state_root=root)
            except Exception:
                pass

            if external_cleaned:
                if rk in pubs:
                    pubs.pop(rk, None)
                    pubs_changed = True
                if release_spark_publication_port(rk, state_root=root):
                    released_ports.append(rk)
            else:
                # Retain durable cleanup record and disable listener by clearing active auth_profile
                if rk in pubs and isinstance(pubs[rk], dict):
                    pubs[rk] = {**pubs[rk], "cleanup_pending": True, "auth_profile": "disabled_pending_cleanup"}
                    pubs_changed = True

        if pubs_changed:
            save_ocliv_publications(pubs, root)
        if all_roles:
            reload_systemd_services(["stratosphere-ingress-proxy.service"])

    if acc.credential_ref:
        creds.delete(acc.credential_ref)
    reg.delete_account(account_id)
    if acc.provider == Provider.OPENAI_DOTS and transport_mode == "native":
        note = (
            "Local binding and encrypted native ChatGPT session credentials were deleted from Stratosphere. "
            "OpenAI's server-side ChatGPT session is NOT remotely revoked — sign out at https://chatgpt.com "
            "if you want to invalidate the remote session."
        )
    else:
        note = (
            "Local binding, credentials, and Stratosphere-issued tokens were removed. "
            "Remote provider authorization (if any) must be revoked in the provider's settings."
        )
    return {
        "disconnected_local": True,
        "account_id": account_id,
        "alias": acc.alias,
        "provider": acc.provider.value,
        "transport_mode": transport_mode,
        "removed_publications": removed_publications,
        "released_ports": released_ports,
        "unresolved_cleanup": unresolved_cleanup,
        "remote_revocation_verified": False,
        "note": note,
    }


def is_beeper_api_reachable(base_url: str = DEFAULT_BEEPER_URL, *, timeout: float = 2.0, transport: Optional[httpx.BaseTransport] = None) -> bool:
    kwargs: dict[str, Any] = {"base_url": base_url.rstrip("/"), "timeout": timeout, "trust_env": False, "follow_redirects": False}
    if transport is not None:
        kwargs["transport"] = transport
    try:
        with httpx.Client(**kwargs) as client:
            r = client.get("/v1/chats")
            return r.status_code in (200, 401, 403)
    except Exception:
        return False


def list_beeper_chats(
    token: str,
    *,
    provider: Optional[Provider] = None,
    base_url: str = DEFAULT_BEEPER_URL,
    transport: Optional[httpx.BaseTransport] = None,
) -> list[dict[str, Any]]:
    """Enumerate Beeper chats via GET /v1/chats and optionally filter by provider's supported networks."""
    kwargs: dict[str, Any] = {"base_url": base_url.rstrip("/"), "timeout": 10.0, "trust_env": False, "follow_redirects": False}
    if transport is not None:
        kwargs["transport"] = transport
    with httpx.Client(**kwargs) as client:
        r = client.get("/v1/chats", headers={"Authorization": f"Bearer {token.strip()}"})
        r.raise_for_status()
        payload = r.json()
    items = payload.get("items", payload) if isinstance(payload, dict) else payload
    if not isinstance(items, list):
        return []
    allowed: Optional[set[str]] = None
    if provider == Provider.HARK:
        allowed = HARK_ALLOWED_NETWORKS
    elif provider == Provider.INSTINCT:
        allowed = INSTINCT_ALLOWED_NETWORKS

    chats: list[dict[str, Any]] = []
    for c in items:
        if not isinstance(c, dict):
            continue
        net = str(c.get("network") or "").strip()
        if allowed is not None and net.lower() not in allowed:
            continue
        chats.append(c)
    return chats


def discover_beeper_sender_candidates(
    token: str,
    chat_id: str,
    *,
    base_url: str = DEFAULT_BEEPER_URL,
    transport: Optional[httpx.BaseTransport] = None,
) -> list[dict[str, str]]:
    """Discover non-self senderID candidates from chat participants and recent inbound messages."""
    kwargs: dict[str, Any] = {"base_url": base_url.rstrip("/"), "timeout": 10.0, "trust_env": False, "follow_redirects": False}
    if transport is not None:
        kwargs["transport"] = transport
    candidates: dict[str, dict[str, str]] = {}
    headers = {"Authorization": f"Bearer {token.strip()}"}
    with httpx.Client(**kwargs) as client:
        try:
            rc = client.get(f"/v1/chats/{chat_id}", headers=headers)
            if rc.status_code == 200 and isinstance(rc.json(), dict):
                chat = rc.json()
                parts = chat.get("participants")
                if isinstance(parts, dict):
                    parts = parts.get("items", [])
                if isinstance(parts, list):
                    for p in parts:
                        if not isinstance(p, dict) or p.get("isSelf") is True:
                            continue
                        sid = str(p.get("id") or p.get("senderID") or "").strip()
                        if sid:
                            candidates[sid] = {
                                "sender_id": sid,
                                "display_name": str(p.get("fullName") or p.get("name") or p.get("username") or sid),
                                "source": "chat_participants",
                            }
        except Exception:
            pass
        try:
            rm = client.get(f"/v1/chats/{chat_id}/messages", headers=headers, params={"limit": 30})
            if rm.status_code == 200:
                mp = rm.json()
                mitems = mp.get("items", mp) if isinstance(mp, dict) else mp
                if isinstance(mitems, list):
                    for m in mitems:
                        if not isinstance(m, dict) or m.get("isSender") is not False:
                            continue
                        sid = str(m.get("senderID") or "").strip()
                        if sid and sid not in candidates:
                            candidates[sid] = {
                                "sender_id": sid,
                                "display_name": str(m.get("senderName") or sid),
                                "source": "recent_messages",
                            }
        except Exception:
            pass
    return list(candidates.values())


# --- Observable readiness state derivation (STS-UX-002) ---

def find_accounts_for_spec(
    reg: Registry,
    spec: ConnectionSpec,
    *,
    exact_alias: Optional[str] = None,
) -> tuple[Optional[AccountIdentity], list[AccountIdentity]]:
    """Return (exact_account, all_matching_accounts) without arbitrary first-account selection (STS-UX-R2-003).

    When exact_alias is provided, never fall back to an unrelated account of the same provider.
    """
    accs = reg.list_accounts(spec.provider)
    if not accs:
        return None, []
    if exact_alias is not None:
        want = exact_alias.strip().lower()
        matched_alias = [a for a in accs if (a.alias or "").strip().lower() == want]
        if len(matched_alias) == 1:
            return matched_alias[0], matched_alias
        return None, matched_alias
    if spec.bridge_instance:
        port = DOTS_INSTANCE_PORTS[spec.bridge_instance]
        matched = [
            a for a in accs
            if (a.binding_id and f":{port}|" in a.binding_id) or (a.alias or "").lower() == spec.bridge_instance
        ]
        if len(matched) == 1:
            return matched[0], matched
        return None, matched
    exact_default = [a for a in accs if (a.alias or "").strip().lower() == spec.default_alias]
    if len(exact_default) == 1:
        return exact_default[0], accs
    if len(accs) == 1 and spec.provider != Provider.GEMINI_SPARK:
        return accs[0], accs
    return None, accs


def _has_active_spark_oauth(reg: Registry, account_id: str) -> bool:
    row = reg._conn.execute(
        "SELECT 1 FROM oauth_tokens WHERE account_id=? AND token_type='access' AND revoked_at IS NULL AND expires_at > ? LIMIT 1",
        (account_id, datetime.now(timezone.utc).timestamp()),
    ).fetchone()
    return row is not None


def inspect_connection_state(
    reg: Registry,
    creds: CredentialStore,
    key: str,
    *,
    state_root: Optional[Path] = None,
    check_live: bool = False,
) -> ConnectionReadiness:
    spec = CONNECTION_SPEC_MAP[key]
    root = state_root or state_root_dir()

    if spec.blocked_reason:
        return ConnectionReadiness(
            key=spec.key,
            label=spec.label,
            provider=spec.provider.value,
            state="Blocked",
            next_action=spec.blocked_reason,
        )

    acc, candidates = find_accounts_for_spec(reg, spec)
    if acc is None and len(candidates) > 1:
        return ConnectionReadiness(
            key=spec.key,
            label=spec.label,
            provider=spec.provider.value,
            state="Ambiguous accounts",
            next_action=f"Multiple {spec.label} accounts enrolled; select explicitly via: stratosphere setup {spec.key}",
            details={"candidate_account_ids": [c.account_id for c in candidates]},
        )

    ag = reg.list_agents(acc.account_id)[0] if acc and reg.list_agents(acc.account_id) else None
    ev = reg.get_verification_evidence(acc.account_id) if acc else None

    if acc is not None:
        vs = acc.verification_status
        qrec = ev.get("qualification_receipt") if isinstance(ev, dict) else None
        full_qualified = bool(
            vs == VerificationState.AGENT_RESPONSE_VERIFIED.value
            and isinstance(qrec, dict)
            and qrec.get("qualified") is True
            and qrec.get("challenge_passed") is True
            and qrec.get("followup_passed") is True
        )
        first_reply_only = bool(
            vs == VerificationState.AGENT_RESPONSE_VERIFIED.value
            and isinstance(ev, dict)
            and ev.get("challenge_verified") is True
            and not full_qualified
        )

        # Optional bounded live health probe for enrolled accounts (STS-UX-R2-005)
        live_connected: Optional[bool] = None
        if check_live and ag is not None:
            try:
                import asyncio as _asyncio
                adapter = build_adapters(reg, creds).get(acc.provider.value)
                if adapter is not None:
                    h = _asyncio.run(adapter.health(ag.agent_id))
                    live_connected = bool(h.connected)
            except Exception:
                live_connected = False

        details: dict[str, Any] = {
            "verification_status": vs,
            "historically_qualified": full_qualified,
            "currently_reachable": live_connected,
            "evidence": ev or {},
        }
        if acc.provider == Provider.GEMINI_SPARK:
            details["spark_stages"] = {
                "oauth_authorized": _has_active_spark_oauth(reg, acc.account_id),
                "mcp_tool_access": bool(isinstance(ev, dict) and ev.get("connected_app_heartbeat_at")),
                "manual_instruction_verified": full_qualified or first_reply_only,
                "autonomous_native_polling": bool(isinstance(ev, dict) and ev.get("autonomous_polling_verified") is True),
            }

        if vs in (VerificationState.DEGRADED.value, VerificationState.REVOKED.value):
            return ConnectionReadiness(
                key=spec.key,
                label=spec.label,
                provider=spec.provider.value,
                state="Degraded",
                account_id=acc.account_id,
                agent_id=ag.agent_id if ag else None,
                alias=acc.alias,
                next_action=f"Re-authorize or repair via: stratosphere setup {spec.key}",
                details=details,
            )
        if full_qualified and live_connected is False:
            return ConnectionReadiness(
                key=spec.key,
                label=spec.label,
                provider=spec.provider.value,
                state="Degraded (unreachable)",
                account_id=acc.account_id,
                agent_id=ag.agent_id if ag else None,
                alias=acc.alias,
                next_action=f"Historically qualified, currently unreachable. Reconnect via: stratosphere setup {spec.key}",
                details=details,
            )
        if full_qualified:
            return ConnectionReadiness(
                key=spec.key,
                label=spec.label,
                provider=spec.provider.value,
                state="Live qualified",
                account_id=acc.account_id,
                agent_id=ag.agent_id if ag else None,
                alias=acc.alias,
                next_action=f"Ready — try: stratosphere chat {acc.alias or spec.key}",
                details=details,
            )
        if first_reply_only:
            return ConnectionReadiness(
                key=spec.key,
                label=spec.label,
                provider=spec.provider.value,
                state="Qualification pending",
                account_id=acc.account_id,
                agent_id=ag.agent_id if ag else None,
                alias=acc.alias,
                next_action=f"First response verified; complete full qualification via: stratosphere setup {spec.key}",
                details=details,
            )
        if vs == VerificationState.SUBSCRIPTION_VERIFIED.value:
            return ConnectionReadiness(
                key=spec.key,
                label=spec.label,
                provider=spec.provider.value,
                state="Qualification pending",
                account_id=acc.account_id,
                agent_id=ag.agent_id if ag else None,
                alias=acc.alias,
                next_action=f"Run qualification: stratosphere setup {spec.key}",
                details=details,
            )
        return ConnectionReadiness(
            key=spec.key,
            label=spec.label,
            provider=spec.provider.value,
            state="Awaiting provider consent",
            account_id=acc.account_id,
            agent_id=ag.agent_id if ag else None,
            alias=acc.alias,
            next_action=f"Finish pairing via: stratosphere setup {spec.key}",
            details=details,
        )

    # Not enrolled yet — inspect infrastructure readiness
    if spec.provider == Provider.META_MUSE:
        if not _default_muse_binary():
            return ConnectionReadiness(spec.key, spec.label, spec.provider.value, "Not installed", next_action="Run: bash scripts/install.sh")
        cookie_path = root / "muse" / "primary" / ".config" / "muse-cli" / "cookies.txt"
        if cookie_path.is_file():
            return ConnectionReadiness(spec.key, spec.label, spec.provider.value, "Infrastructure ready", next_action="Run: stratosphere setup muse")
        return ConnectionReadiness(spec.key, spec.label, spec.provider.value, "Awaiting authentication", next_action="Run: stratosphere setup muse")

    if spec.bridge_instance:
        cfg_path = root / "dots-bridges" / spec.bridge_instance / "bridge.toml"
        if not cfg_path.is_file():
            return ConnectionReadiness(spec.key, spec.label, spec.provider.value, "Not installed", next_action="Run: bash scripts/install.sh")
        env = read_service_env(root)
        host_val = env.get(DOTS_HOST_ENV_KEYS[spec.bridge_instance], "").strip()
        if not host_val or host_val in ("127.0.0.1", "localhost"):
            # Outbound-only native Dots transport is available immediately without public ingress!
            return ConnectionReadiness(
                spec.key,
                spec.label,
                spec.provider.value,
                "Awaiting authentication",
                next_action=f"Connect via native session (no ingress) or OAuth bridge: stratosphere setup {spec.key}",
            )
        if check_live:
            try:
                subs = list_dots_subscriptions(spec.bridge_instance, state_root=root)
                if subs:
                    return ConnectionReadiness(
                        spec.key, spec.label, spec.provider.value, "Connected",
                        next_action=f"Subscription detected — enroll via: stratosphere setup {spec.key}",
                        details={"subscriptions": len(subs)},
                    )
            except Exception:
                pass
        return ConnectionReadiness(
            spec.key, spec.label, spec.provider.value, "Awaiting subscription",
            next_action=f"Pair and subscribe Dot: stratosphere setup {spec.key}",
        )

    if spec.requires_beeper:
        beeper_bin = Path.home() / ".local" / "bin" / "beeper-desktop.AppImage"
        if not beeper_bin.is_file() and not shutil.which("beeper"):
            return ConnectionReadiness(
                spec.key, spec.label, spec.provider.value, "Not installed",
                next_action="Install Beeper Desktop: bash scripts/install-beeper-linux.sh",
            )
        if get_shared_beeper_token(creds):
            return ConnectionReadiness(
                spec.key, spec.label, spec.provider.value, "Infrastructure ready",
                next_action=f"Select conversation: stratosphere setup {spec.key}",
            )
        return ConnectionReadiness(
            spec.key, spec.label, spec.provider.value, "Awaiting authentication",
            next_action=f"Connect Beeper Desktop: stratosphere setup {spec.key}",
        )

    if spec.requires_ingress:
        env = read_service_env(root)
        if spec.provider == Provider.POKE:
            poke_base = env.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL", "").strip()
            cb_host = env.get("STRATOSPHERE_INGRESS_HOST", "").strip()
            if poke_base.startswith("https://") or (cb_host and cb_host not in ("127.0.0.1", "localhost")):
                return ConnectionReadiness(
                    spec.key, spec.label, spec.provider.value, "Awaiting authentication",
                    next_action="Connect Poke: stratosphere setup poke",
                )
            return ConnectionReadiness(
                spec.key, spec.label, spec.provider.value, "Awaiting ingress authorization",
                next_action="Configure Poke callback ingress (works on single-host Ocliv): stratosphere setup poke",
            )
        cb_host = env.get("STRATOSPHERE_INGRESS_HOST", "").strip()
        if not cb_host or cb_host in ("127.0.0.1", "localhost"):
            return ConnectionReadiness(
                spec.key, spec.label, spec.provider.value, "Awaiting ingress authorization",
                next_action="Configure origin-only HTTPS ingress: stratosphere setup ingress",
            )
        return ConnectionReadiness(
            spec.key, spec.label, spec.provider.value, "Awaiting authentication",
            next_action=f"Connect {spec.label}: stratosphere setup {spec.key}",
        )

    return ConnectionReadiness(spec.key, spec.label, spec.provider.value, "Awaiting authentication", next_action=f"Run: stratosphere setup {spec.key}")


def inspect_account_state(
    reg: Registry,
    creds: CredentialStore,
    acc: AccountIdentity,
    *,
    key: Optional[str] = None,
    label: Optional[str] = None,
    state_root: Optional[Path] = None,
    check_live: bool = False,
) -> ConnectionReadiness:
    """Derive truthful readiness state for a single enrolled account (including multi-account Spark)."""
    row_key = key or acc.alias or acc.account_id
    if label:
        row_label = label
    elif acc.provider == Provider.GEMINI_SPARK:
        row_label = f"Gemini Spark ({acc.alias or acc.account_id})"
    else:
        row_label = acc.display_name or acc.alias or acc.account_id

    ag = reg.list_agents(acc.account_id)[0] if reg.list_agents(acc.account_id) else None
    ev = reg.get_verification_evidence(acc.account_id)
    vs = acc.verification_status
    qrec = ev.get("qualification_receipt") if isinstance(ev, dict) else None
    full_qualified = bool(
        vs == VerificationState.AGENT_RESPONSE_VERIFIED.value
        and isinstance(qrec, dict)
        and qrec.get("qualified") is True
        and qrec.get("challenge_passed") is True
        and qrec.get("followup_passed") is True
    )
    first_reply_only = bool(
        vs == VerificationState.AGENT_RESPONSE_VERIFIED.value
        and isinstance(ev, dict)
        and ev.get("challenge_verified") is True
        and not full_qualified
    )

    live_connected: Optional[bool] = None
    if check_live and ag is not None:
        try:
            import asyncio as _asyncio
            adapter = build_adapters(reg, creds).get(acc.provider.value)
            if adapter is not None:
                h = _asyncio.run(adapter.health(ag.agent_id))
                live_connected = bool(h.connected)
        except Exception:
            live_connected = False

    details: dict[str, Any] = {
        "verification_status": vs,
        "historically_qualified": full_qualified,
        "currently_reachable": live_connected,
        "evidence": ev or {},
    }

    if acc.provider == Provider.GEMINI_SPARK:
        oauth_auth = _has_active_spark_oauth(reg, acc.account_id)
        mcp_seen = bool(isinstance(ev, dict) and ev.get("connected_app_heartbeat_at"))
        manual_ok = full_qualified or first_reply_only
        auto_ok = bool(isinstance(ev, dict) and ev.get("autonomous_polling_verified") is True)
        details["spark_stages"] = {
            "oauth_authorized": oauth_auth,
            "mcp_tool_access": mcp_seen,
            "manual_instruction_verified": manual_ok,
            "autonomous_native_polling": auto_ok,
        }
        setup_cmd = f"stratosphere setup spark --alias {acc.alias}" if acc.alias else "stratosphere setup spark"
        if vs == VerificationState.REVOKED.value:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "Revoked", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Reconnect via: {setup_cmd}", details=details)
        if vs == VerificationState.DEGRADED.value:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "Degraded", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Repair via: {setup_cmd}", details=details)
        if full_qualified and auto_ok:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "Live qualified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action="Autonomous native polling verified", details=details)
        if full_qualified:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "Live qualified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action="Ready (configure Gemini scheduled task for autonomous polling)", details=details)
        if first_reply_only:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "Correlated communication verified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Complete follow-up qualification: {setup_cmd}", details=details)
        if mcp_seen:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "MCP access verified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Run qualification challenge: {setup_cmd}", details=details)
        if oauth_auth:
            return ConnectionReadiness(row_key, row_label, acc.provider.value, "OAuth authorized", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Invoke report_spark_status in Gemini, then run: {setup_cmd}", details=details)
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Awaiting consent", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Approve OAuth consent in browser: {setup_cmd}", details=details)

    if vs in (VerificationState.DEGRADED.value, VerificationState.REVOKED.value):
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Degraded", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Re-authorize or repair via: stratosphere setup {row_key}", details=details)
    if full_qualified and live_connected is False:
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Degraded (unreachable)", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Historically qualified, currently unreachable. Reconnect via: stratosphere setup {row_key}", details=details)
    if full_qualified:
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Live qualified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Ready — run: stratosphere chat {acc.alias or row_key}", details=details)
    if first_reply_only:
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Partially qualified", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Complete follow-up qualification: stratosphere setup {row_key}", details=details)
    if vs == VerificationState.SUBSCRIPTION_VERIFIED.value:
        return ConnectionReadiness(row_key, row_label, acc.provider.value, "Connected", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Run live qualification: stratosphere setup {row_key}", details=details)
    return ConnectionReadiness(row_key, row_label, acc.provider.value, "Connected", acc.account_id, ag.agent_id if ag else None, acc.alias, next_action=f"Complete verification: stratosphere setup {row_key}", details=details)


def summarize_connection_counts(rows: list[ConnectionReadiness]) -> tuple[int, int]:
    """Return (qualified_count, total_qualifiable_count) dynamically from displayed connection rows."""
    qualifiable = [r for r in rows if r.provider != Provider.FASHO.value]
    qualified = sum(1 for r in qualifiable if r.state == "Live qualified")
    return qualified, len(qualifiable)


def inspect_all_connections(
    reg: Registry,
    creds: CredentialStore,
    *,
    state_root: Optional[Path] = None,
    check_live: bool = False,
) -> list[ConnectionReadiness]:
    rows: list[ConnectionReadiness] = []
    seen_account_ids: set[str] = set()
    for spec in CONNECTION_SPECS:
        if spec.provider == Provider.GEMINI_SPARK:
            spark_accs = reg.list_accounts(Provider.GEMINI_SPARK)
            if spark_accs:
                for sa in spark_accs:
                    seen_account_ids.add(sa.account_id)
                    rows.append(inspect_account_state(reg, creds, sa, state_root=state_root, check_live=check_live))
                continue
        row = inspect_connection_state(reg, creds, spec.key, state_root=state_root, check_live=check_live)
        if row.account_id:
            seen_account_ids.add(row.account_id)
        rows.append(row)
    # Also surface any extra dynamically enrolled accounts (e.g. additional Dots/Muse accounts)
    for acc in reg.list_accounts():
        if acc.account_id not in seen_account_ids:
            seen_account_ids.add(acc.account_id)
            rows.append(inspect_account_state(reg, creds, acc, state_root=state_root, check_live=check_live))
    return rows


# --- Authorized qualification sequence (STS-UX-013) ---

async def run_qualification_sequence(
    reg: Registry,
    creds: CredentialStore,
    account_id: str,
    *,
    timeout_s: int = 45,
    run_followup: bool = True,
) -> dict[str, Any]:
    """Run the authorized harmless qualification sequence and persist a sanitized receipt.

    Never marks live-qualified from authentication or HTTP acceptance alone.
    """
    acc = reg.get_account(account_id)
    if not acc:
        return {"qualified": False, "error_code": "account_not_found", "error": "Account not found"}

    adapter = build_adapters(reg, creds).get(acc.provider.value)
    if adapter is None:
        return {"qualified": False, "error_code": "unsupported_provider", "error": f"No adapter for {acc.provider.value}"}

    # 1. Identity verification + unique harmless challenge
    ver = await adapter.verify_account(account_id, run_challenge=True, challenge_timeout_s=timeout_s)
    # STS-R15-019: Separate qualification dimensions truthfully.
    # Never treat operator-declared Spark aliases as provider-verified Google identity.
    is_spark = acc.provider == Provider.GEMINI_SPARK
    auth_verified = bool(ver.verified or ver.verification_status in (
        VerificationState.BRIDGE_AUTHENTICATED.value,
        VerificationState.SUBSCRIPTION_VERIFIED.value,
        VerificationState.AGENT_RESPONSE_VERIFIED.value,
    ))
    account_identity_verified = bool(ver.verified and ver.external_account_id and not is_spark)
    ags = reg.list_agents(account_id)
    agent_id = ags[0].agent_id if ags else None
    agent_binding_verified = bool(agent_id and ver.verified)
    challenge_passed = bool(ver.verified and ver.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value)

    receipt: dict[str, Any] = {
        "account_id": account_id,
        "alias": acc.alias,
        "provider": acc.provider.value,
        "qualified_at": datetime.now(timezone.utc).isoformat(),
        "authentication_verified": auth_verified,
        "account_identity_verified": account_identity_verified,
        "identity_verified": account_identity_verified if is_spark else ver.verified,
        "agent_binding_verified": agent_binding_verified,
        "delivery_verified": challenge_passed,
        "response_verified": challenge_passed,
        "verification_status": ver.verification_status,
        "external_account_id": ver.external_account_id,
        "challenge_request_id": ver.challenge_request_id,
        "challenge_passed": challenge_passed,
        "followup_passed": False,
        "continuity_status": "not_checked",
        "health_connected": False,
        "autonomous_behavior_verified": False,
        "qualified": False,
    }

    ftok: Optional[str] = None

    if receipt["challenge_passed"]:
        # 2. Harmless follow-up communication
        if run_followup and agent_id:
            ftok = reg.new_id("fup-")
            f_res = await adapter.send(
                SendRequest(
                    agent_id=agent_id,
                    content=f"Stratosphere follow-up check [{ftok}]: reply with {ftok}",
                    correlation_id=ftok,
                    wait=True,
                    timeout_s=timeout_s,
                    qualification_mode=True,
                )
            )
            receipt["followup_request_id"] = f_res.local_request_id
            receipt["followup_passed"] = (
                f_res.status == OperationStatus.RESPONSE_RECEIVED.value
                and isinstance(f_res.reply, str)
                and ftok in f_res.reply
            )
            if not receipt["followup_passed"]:
                receipt["error_code"] = f_res.error_code or "followup_failed"
                receipt["error_message"] = f_res.error_message or "Follow-up communication did not return expected correlated token"

        # 3. Conversation continuity check (STS-R15-019):
        # Require agent-authored responses (excluding operator prompts) AND both challenge + follow-up
        # in the same verified conversation when follow-up was run!
        if agent_id:
            try:
                hist = await adapter.history(HistoryRequest(agent_id=agent_id, limit=20))
                challenge_tok = (ver.details or {}).get("challenge_token") if isinstance(ver.details, dict) else None
                agent_msgs = [
                    m for m in hist.messages
                    if (m.role or "").lower() not in ("user", "operator", "human")
                    and not (m.content or "").startswith("Stratosphere follow-up check [")
                    and not (m.content or "").startswith("Stratosphere verification check [")
                ]
                agent_corpus = "\n".join(m.content or "" for m in agent_msgs)
                has_challenge = bool(challenge_tok and challenge_tok in agent_corpus)
                has_followup = bool(ftok and ftok in agent_corpus)
                conv_ids = {m.conversation_id for m in agent_msgs if m.conversation_id}
                same_conv = len(conv_ids) <= 1
                if run_followup and ftok:
                    if has_challenge and has_followup and same_conv:
                        receipt["continuity_status"] = "verified"
                    else:
                        receipt["continuity_status"] = "unconfirmed"
                elif has_challenge and same_conv:
                    receipt["continuity_status"] = "verified"
                else:
                    receipt["continuity_status"] = "unconfirmed"
                receipt["history_messages_observed"] = len(hist.messages)
                receipt["agent_authored_messages_observed"] = len(agent_msgs)
            except NotImplementedError:
                receipt["continuity_status"] = "unsupported"
            except Exception:
                receipt["continuity_status"] = "error"

            try:
                h = await adapter.health(agent_id)
                receipt["health_connected"] = bool(h.connected)
            except Exception:
                receipt["health_connected"] = False

        if is_spark:
            ev_now = reg.get_verification_evidence(account_id) or {}
            receipt["autonomous_behavior_verified"] = bool(ev_now.get("autonomous_polling_verified"))

        receipt["qualified"] = bool(
            receipt["challenge_passed"]
            and (not run_followup or receipt["followup_passed"])
            and receipt["health_connected"]
        )
    else:
        receipt["error_code"] = ver.error_code
        receipt["error_message"] = ver.error_message

    # Always persist sanitized qualification receipt (including failed/incomplete!) WITHOUT
    # overwriting a newly observed degraded/revoked verification_status (STS-UX-R2-005).
    latest_acc = reg.get_account(account_id)
    current_vs = latest_acc.verification_status if latest_acc else ver.verification_status
    preserve_vs = (
        current_vs
        if current_vs in (VerificationState.DEGRADED.value, VerificationState.REVOKED.value)
        else ver.verification_status
    )
    existing_ev = reg.get_verification_evidence(account_id) or {}
    merged_ev = {
        **existing_ev,
        "qualification_receipt": {
            "qualified": receipt["qualified"],
            "qualified_at": receipt["qualified_at"],
            "authentication_verified": receipt["authentication_verified"],
            "account_identity_verified": receipt["account_identity_verified"],
            "agent_binding_verified": receipt["agent_binding_verified"],
            "delivery_verified": receipt["delivery_verified"],
            "response_verified": receipt["response_verified"],
            "challenge_request_id": receipt["challenge_request_id"],
            "challenge_passed": receipt["challenge_passed"],
            "followup_passed": receipt["followup_passed"],
            "continuity_status": receipt["continuity_status"],
            "health_connected": receipt["health_connected"],
            "autonomous_behavior_verified": receipt["autonomous_behavior_verified"],
            "error_code": receipt.get("error_code"),
        },
    }
    reg.update_account_verification(account_id, preserve_vs, evidence=merged_ev)
    return receipt
