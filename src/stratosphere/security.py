"""Security boundaries, canonical binding identities, and sanitized errors."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit

import httpx

LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
PROFILE_NAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$")
CHANNEL_RE = re.compile(r"^[\w.-]{1,128}$")
SUBSCRIPTION_ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")


class SecurityValidationError(ValueError):
    """Raised when a URL, binding, or profile violates security boundaries."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _load_trusted_bridge_config() -> tuple[set[str], set[str]]:
    """Return (trusted_origins, trusted_hosts) from env and optional operator file."""
    origins: set[str] = set()
    hosts: set[str] = set()

    raw_origins = os.environ.get("STRATOSPHERE_DOTS_TRUSTED_ORIGINS", "")
    for item in raw_origins.split(","):
        item = item.strip().rstrip("/")
        if item:
            origins.add(item.lower())

    raw_hosts = os.environ.get("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "")
    for item in raw_hosts.split(","):
        item = item.strip().lower()
        if item:
            hosts.add(item)

    cfg_path_raw = os.environ.get("STRATOSPHERE_TRUSTED_BRIDGES_FILE")
    cfg_path = (
        Path(cfg_path_raw).expanduser()
        if cfg_path_raw
        else (Path.home() / ".stratosphere" / "trusted_bridges.json")
    )
    if cfg_path.is_file():
        try:
            data = json.loads(cfg_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                for o in data.get("trusted_origins", []):
                    if isinstance(o, str) and o.strip():
                        origins.add(o.strip().rstrip("/").lower())
                for h in data.get("trusted_hosts", []):
                    if isinstance(h, str) and h.strip():
                        hosts.add(h.strip().lower())
                for inst in data.get("instances", {}).values() if isinstance(data.get("instances"), dict) else []:
                    if isinstance(inst, dict):
                        for k in ("local_url", "bridge_url", "public_url"):
                            val = inst.get(k)
                            if isinstance(val, str) and val.strip():
                                origins.add(val.strip().rstrip("/").lower())
        except Exception:
            pass

    return origins, hosts


def canonicalize_bridge_url(
    url: str,
    *,
    allow_loopback_http: bool = True,
    require_trusted: bool = True,
) -> str:
    """Validate and canonicalize a Dots Bridge base URL.

    Enforces:
    - HTTPS for all non-loopback endpoints; HTTP allowed only for explicit loopback.
    - No embedded credentials, path, query, fragment, or whitespace.
    - Fail-closed destination trust: non-loopback destinations must be explicitly
      listed in STRATOSPHERE_DOTS_TRUSTED_ORIGINS, STRATOSPHERE_DOTS_ALLOWED_HOSTS,
      or trusted_bridges.json.
    """
    if not isinstance(url, str) or not url.strip():
        raise SecurityValidationError("invalid_bridge_url", "bridge_url must be a non-empty URL")
    raw = url.strip()
    if any(ch.isspace() for ch in raw):
        raise SecurityValidationError("invalid_bridge_url", "bridge_url must not contain whitespace")
    parsed = urlsplit(raw)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower()
    if not host:
        raise SecurityValidationError("invalid_bridge_url", "bridge_url missing hostname")
    if parsed.username is not None or parsed.password is not None:
        raise SecurityValidationError("invalid_bridge_url", "bridge_url must not contain credentials")
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise SecurityValidationError("invalid_bridge_url", "bridge_url must be an origin without path, query, or fragment")
    try:
        port = parsed.port
    except ValueError:
        raise SecurityValidationError("invalid_bridge_url", "bridge_url has invalid port") from None

    is_loopback = host in LOOPBACK_HOSTS
    if scheme == "https":
        pass
    elif scheme == "http" and allow_loopback_http and is_loopback:
        pass
    else:
        raise SecurityValidationError(
            "insecure_bridge_url",
            "bridge_url must use https (http is permitted only for loopback hosts)",
        )

    host_fmt = f"[{host}]" if ":" in host else host
    default_port = 443 if scheme == "https" else 80
    if port is not None and port != default_port:
        canonical = f"{scheme}://{host_fmt}:{port}"
    else:
        canonical = f"{scheme}://{host_fmt}"

    if require_trusted and not is_loopback:
        trusted_origins, trusted_hosts = _load_trusted_bridge_config()
        if canonical.lower() not in trusted_origins and host not in trusted_hosts:
            raise SecurityValidationError(
                "untrusted_bridge_destination",
                "bridge_url is not in operator-approved trusted destinations",
            )

    return canonical


def validate_subscription_id(subscription_id: Optional[str]) -> str:
    if not isinstance(subscription_id, str) or not SUBSCRIPTION_ID_RE.fullmatch(subscription_id.strip()):
        raise SecurityValidationError("invalid_subscription_id", "subscription_id is missing or invalid")
    return subscription_id.strip()


def validate_channel(channel: Optional[str]) -> str:
    value = (channel or "default").strip()
    if not CHANNEL_RE.fullmatch(value):
        raise SecurityValidationError("invalid_channel", "channel must match ^[\\w.-]{1,128}$")
    return value


def canonical_dots_binding_id(canonical_origin: str, subscription_id: str) -> str:
    """Canonical unique identity for an underlying Dots subscription binding.

    consumer_id is intentionally excluded because it identifies application-side
    cursor consumption, not the underlying Dot subscription.
    """
    return f"dots:{canonical_origin.lower()}|{subscription_id.strip()}"


def trusted_muse_profiles_root(base_dir: Optional[Path] = None) -> Path:
    if base_dir is not None:
        root = Path(base_dir).expanduser().resolve()
    else:
        env_root = os.environ.get("STRATOSPHERE_MUSE_PROFILES_DIR")
        root = Path(env_root).expanduser().resolve() if env_root else (Path.home() / ".stratosphere" / "muse").resolve()
    root.mkdir(parents=True, exist_ok=True)
    os.chmod(root, 0o700)
    return root


def resolve_trusted_muse_profile(
    profile_name: Optional[str] = None,
    *,
    base_dir: Optional[Path] = None,
    create: bool = False,
) -> tuple[str, Path]:
    """Resolve an operator-owned Muse profile directory by safe profile name only.

    Rejects arbitrary filesystem paths, traversal segments, and symlinks escaping
    the operator-owned profiles root.
    """
    name = (profile_name or "primary").strip()
    if not PROFILE_NAME_RE.fullmatch(name):
        raise SecurityValidationError(
            "invalid_muse_profile",
            "muse_profile must be a simple name (alphanumeric, -, _), not a filesystem path",
        )
    root = trusted_muse_profiles_root(base_dir)
    candidate = root / name
    if candidate.is_symlink():
        raise SecurityValidationError("invalid_muse_profile", "muse profile must not be a symlink")
    resolved = candidate.resolve()
    if resolved.parent != root:
        raise SecurityValidationError("invalid_muse_profile", "muse profile escapes trusted root")
    if create:
        resolved.mkdir(parents=True, exist_ok=True)
        os.chmod(resolved, 0o700)
        cfg_dir = resolved / ".config" / "muse-cli"
        cfg_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(resolved / ".config", 0o700)
        os.chmod(cfg_dir, 0o700)
    return name, resolved


def canonical_muse_binding_id(profile_dir: Path) -> str:
    return f"muse:{profile_dir.resolve()}"


def make_httpx_client(
    base_url: str,
    timeout: float = 60.0,
    transport: Optional[httpx.AsyncBaseTransport] = None,
) -> httpx.AsyncClient:
    """Create a hardened AsyncClient with redirects and implicit proxy env disabled."""
    kwargs = {
        "base_url": base_url,
        "timeout": timeout,
        "follow_redirects": False,
        "trust_env": False,
    }
    if transport is not None:
        kwargs["transport"] = transport
    return httpx.AsyncClient(**kwargs)


def validate_oauth_redirect_uri(uri: str) -> bool:
    """Shared strict OAuth 2.1 redirect URI validator (used by both DCR and CIMD).

    Requires:
    - Absolute URI, non-empty, <= 2048 chars, no whitespace or control characters.
    - HTTPS scheme, or HTTP strictly for explicit loopback hosts (127.0.0.1, localhost, ::1).
    - No embedded userinfo (username/password or '@' in authority).
    - No fragment ('#').
    - Valid hostname and port (1..65535); rejects malformed IPv6 authorities and backslashes.
    """
    if not isinstance(uri, str) or not uri or len(uri) > 2048:
        return False
    if uri != uri.strip():
        return False
    if "#" in uri or any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7F for c in uri):
        return False
    try:
        parts = urlsplit(uri)
        port = parts.port
    except ValueError:
        return False
    if parts.fragment:
        return False
    if not parts.netloc or "\\" in parts.netloc or "@" in parts.netloc:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    if port is not None and not (1 <= port <= 65535):
        return False
    hostname = parts.hostname
    if not hostname:
        return False
    scheme = (parts.scheme or "").lower()
    if scheme == "https":
        return True
    if scheme == "http" and hostname.lower() in LOOPBACK_HOSTS:
        return True
    return False


def sanitize_error(code: str, detail: str = "") -> tuple[str, str]:
    """Return a structured, sanitized (error_code, error_message) pair."""
    safe_code = re.sub(r"[^a-z0-9_]+", "_", (code or "error").lower()).strip("_") or "error"
    safe_msg = (detail or safe_code).replace("\n", " ").replace("\r", " ").strip()
    if len(safe_msg) > 200:
        safe_msg = safe_msg[:197] + "..."
    return safe_code, safe_msg
