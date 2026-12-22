"""Opt-in single-pass relay CLI (`python -m pilot.relay_once`).

Security contract:
- NOT a daemon: executes one poll/reconcile pass and exits (safe to re-run after restart).
- NEVER accepts tokens via CLI arguments (no --scoped-token flag). Reads the scoped
  Stratosphere token ONLY from a protected file descriptor (--token-fd), a mode-0600
  file (--token-file / STRATOSPHERE_RELAY_TOKEN_FILE), or STRATOSPHERE_RELAY_TOKEN env.
- Reads the source bridge API key directly from its existing 0600 bridge.toml.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from pathlib import Path
import stat
import sys
import tomllib
from typing import Optional

from dots_bridge.client import AsyncBridgeClient

from stratosphere.client import StratosphereClient

from .queue import PilotQueue
from .relay import RelayOnceRunner, RelayRoster


def _read_secret_file_checked(path: Path, label: str) -> str:
    if not path.is_file():
        raise ValueError(f"{label} file not found: {path}")
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise ValueError(f"{label} file {path} has overly permissive mode {oct(mode)}; require 0600 or 0400")
    val = path.read_text(encoding="utf-8").strip()
    if not val:
        raise ValueError(f"{label} file is empty: {path}")
    return val


def read_relay_token(*, token_fd: Optional[int] = None, token_file: Optional[Path] = None) -> str:
    """Load scoped Stratosphere token from a protected FD, 0600 file, or environment variable."""
    if token_fd is not None:
        with os.fdopen(token_fd, "r", encoding="utf-8", closefd=False) as fh:
            tok = fh.read().strip()
    elif token_file is not None:
        tok = _read_secret_file_checked(token_file, "relay token")
    elif os.environ.get("STRATOSPHERE_RELAY_TOKEN_FILE"):
        tok = _read_secret_file_checked(Path(os.environ["STRATOSPHERE_RELAY_TOKEN_FILE"]), "relay token")
    elif os.environ.get("STRATOSPHERE_RELAY_TOKEN"):
        tok = os.environ["STRATOSPHERE_RELAY_TOKEN"].strip()
    else:
        raise ValueError(
            "No scoped relay token source configured; provide --token-fd, --token-file (0600), "
            "STRATOSPHERE_RELAY_TOKEN_FILE, or STRATOSPHERE_RELAY_TOKEN."
        )
    if not tok.startswith("st_tok_"):
        raise ValueError("Relay requires a narrowly scoped st_tok_* token (never STRATOSPHERE_API_TOKEN)")
    return tok


def load_bridge_config(bridge_toml: Path) -> tuple[str, str]:
    """Read local loopback URL and API key from an existing 0600 dots-bridge bridge.toml."""
    if not bridge_toml.is_file():
        raise ValueError(f"bridge.toml not found: {bridge_toml}")
    mode = stat.S_IMODE(bridge_toml.stat().st_mode)
    if mode & 0o077:
        raise ValueError(f"bridge.toml {bridge_toml} has overly permissive mode {oct(mode)}; require 0600")
    with bridge_toml.open("rb") as fh:
        cfg = tomllib.load(fh)
    host = str(cfg.get("host") or "127.0.0.1")
    port = int(cfg["port"])
    api_key = str(cfg["api_key"]).strip()
    if not api_key:
        raise ValueError("bridge.toml missing api_key")
    return f"http://{host}:{port}", api_key


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run one restart-safe pass of the project-scoped nonce relay."
    )
    parser.add_argument("--project-id", required=True, help="Explicit project_id admitted by this relay")
    parser.add_argument("--queue-db", type=Path, required=True, help="Separate local SQLite receipt ledger path")
    parser.add_argument("--source-bridge-toml", type=Path, required=True, help="Path to existing 0600 source bridge.toml")
    parser.add_argument("--source-channel", default="default", help="Source bridge channel name")
    parser.add_argument("--source-consumer-id", default="stratosphere-pilot-relay-v1", help="Dedicated bridge consumer ID")
    parser.add_argument("--source-agent-id", required=True, help="Immutable Stratosphere agent_id for OverlordGPT")
    parser.add_argument("--peer-dot-agent-id", required=True, help="Immutable Stratosphere agent_id for second Dot")
    parser.add_argument("--muse-agent-id", default=None, help="Immutable Stratosphere agent_id for Muse (optional)")
    parser.add_argument("--muse-thread-id", default=None, help="Dedicated Muse thread/conversation ID (optional)")
    parser.add_argument(
        "--allow-dot-only-when-muse-blocked",
        action="store_true",
        help="Allow Dot-to-Dot completion receipt if Muse is blocked/not_run (still reports Muse truthfully)",
    )
    parser.add_argument("--base-url", default="http://127.0.0.1:8799", help="Loopback Stratosphere HTTP URL")
    parser.add_argument("--token-fd", type=int, default=None, help="Protected file descriptor carrying st_tok_*")
    parser.add_argument("--token-file", type=Path, default=None, help="Mode-0600 file carrying st_tok_*")
    args = parser.parse_args(argv)

    try:
        token = read_relay_token(token_fd=args.token_fd, token_file=args.token_file)
        bridge_url, bridge_api_key = load_bridge_config(args.source_bridge_toml)
        roster = RelayRoster(
            project_id=args.project_id,
            source_bridge_id=bridge_url,
            source_channel=args.source_channel,
            source_consumer_id=args.source_consumer_id,
            source_agent_id=args.source_agent_id,
            peer_dot_agent_id=args.peer_dot_agent_id,
            muse_agent_id=args.muse_agent_id,
            muse_thread_id=args.muse_thread_id,
            require_muse=not args.allow_dot_only_when_muse_blocked,
        )
    except ValueError as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2

    async def _run() -> dict:
        queue = PilotQueue(args.queue_db)
        bridge = AsyncBridgeClient(bridge_url, api_key=bridge_api_key)
        # Enclosing HTTP deadline (90s) gives ample room above Muse's 45s wait + 15s subprocess headroom.
        client = StratosphereClient(base_url=args.base_url, token=token, timeout=90.0)
        try:
            runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bridge, client=client)
            return await runner.step_once()
        finally:
            await bridge.aclose()
            queue.close()

    summary = asyncio.run(_run())
    print(json.dumps(summary, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
