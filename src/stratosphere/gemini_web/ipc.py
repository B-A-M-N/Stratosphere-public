"""Same-user Unix domain socket IPC with strict schema validation and SO_PEERCRED UID checks."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import socket
import struct
from typing import Any, Optional

from .driver import DriverError, Observation

MAX_IPC_BYTES = 65536
ALLOWED_COMMANDS = frozenset({"preflight", "spawn", "reopen", "observe", "instruct", "stop", "release"})

_ALLOWED_FIELDS: dict[str, frozenset[str]] = {
    "preflight": frozenset(),
    "spawn": frozenset({"marker", "text"}),
    "reopen": frozenset({"thread_ref", "marker"}),
    "observe": frozenset({"thread_ref"}),
    "instruct": frozenset({"thread_ref", "turn_ref", "text"}),
    "stop": frozenset({"thread_ref", "turn_ref"}),
    "release": frozenset({"thread_ref"}),
}


def default_socket_dir() -> Path:
    xdg = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    base = Path(xdg) if xdg else (Path.home() / ".stratosphere" / "run")
    d = base / "stratosphere-gemini-web"
    d.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        os.chmod(d, 0o700)
    except OSError:
        pass
    return d


def socket_path_for_profile(profile_ref: str, *, runtime_dir: Optional[Path] = None) -> Path:
    safe = "".join(c if (c.isalnum() or c in "-_") else "_" for c in (profile_ref or "default"))[:48]
    base = runtime_dir if runtime_dir is not None else default_socket_dir()
    base.mkdir(parents=True, exist_ok=True, mode=0o700)
    return base / f"worker-{safe}.sock"


def verify_peer_uid(sock: socket.socket) -> int:
    """Verify via SO_PEERCRED that the connecting Unix socket peer has the exact same UID."""
    if not hasattr(socket, "SO_PEERCRED"):
        raise DriverError("ipc_peercred_unsupported", "SO_PEERCRED is required for same-user worker IPC")
    creds = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    _pid, uid, _gid = struct.unpack("3i", creds)
    if uid != os.getuid():
        raise DriverError("ipc_unauthorized_uid", "Rejected IPC connection from different OS user")
    return uid


def validate_ipc_request(payload: Any) -> tuple[str, dict[str, Any]]:
    """Validate bounded JSON IPC command against the strict allowlist (no evaluate/selector/shell)."""
    if not isinstance(payload, dict):
        raise DriverError("ipc_invalid_request", "IPC payload must be a JSON object")
    cmd = payload.get("cmd")
    if not isinstance(cmd, str) or cmd not in ALLOWED_COMMANDS:
        raise DriverError("ipc_command_disallowed", f"Command '{cmd}' is not permitted on Gemini Web worker IPC")
    args = payload.get("args")
    if args is None:
        args = {}
    if not isinstance(args, dict):
        raise DriverError("ipc_invalid_args", "IPC args must be a JSON object")
    allowed = _ALLOWED_FIELDS[cmd]
    extra = set(args.keys()) - allowed
    if extra:
        raise DriverError("ipc_unexpected_fields", f"Unexpected IPC fields for {cmd}: {sorted(extra)}")
    for req_key in allowed:
        val = args.get(req_key)
        if not isinstance(val, str) or not val.strip():
            raise DriverError("ipc_missing_field", f"Required non-empty string field '{req_key}' missing for {cmd}")
    return cmd, args


def observation_to_dict(obs: Observation) -> dict[str, Any]:
    return {
        "thread_ref": obs.thread_ref,
        "phase": obs.phase,
        "turn_ref": obs.turn_ref,
        "answer": obs.answer,
        "terminal_evidence": obs.terminal_evidence,
        "partial_text": obs.partial_text,
        "error_code": obs.error_code,
        "error_message": obs.error_message,
        "source": obs.source,
        "account_label": obs.account_label,
        "extra_metadata": obs.extra_metadata,
    }


def observation_from_dict(data: dict[str, Any]) -> Observation:
    return Observation(
        thread_ref=data.get("thread_ref"),
        phase=str(data.get("phase") or "unknown"),
        turn_ref=data.get("turn_ref"),
        answer=data.get("answer"),
        terminal_evidence=data.get("terminal_evidence"),
        partial_text=data.get("partial_text"),
        error_code=data.get("error_code"),
        error_message=data.get("error_message"),
        source=str(data.get("source") or "driver"),
        account_label=data.get("account_label"),
        extra_metadata=data.get("extra_metadata") if isinstance(data.get("extra_metadata"), dict) else None,
    )


class UnixSocketTaskDriver:
    """TaskDriver client talking to a single-owner local browser worker over a 0600 Unix socket.

    Never retries on disconnect; reports browser_lost so the adapter preserves last-known state
    or forces reconciliation.
    """

    def __init__(self, socket_path: Path, *, timeout_s: float = 30.0):
        self.socket_path = Path(socket_path)
        self.timeout_s = max(1.0, float(timeout_s))

    async def _rpc(self, cmd: str, args: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        req = {"cmd": cmd, "args": args or {}}
        validate_ipc_request(req)
        raw = (json.dumps(req, separators=(",", ":")) + "\n").encode("utf-8")
        if len(raw) > MAX_IPC_BYTES:
            raise DriverError("ipc_payload_too_large", "IPC request exceeds maximum bounded size")
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_unix_connection(str(self.socket_path)),
                timeout=self.timeout_s,
            )
        except OSError as exc:
            raise DriverError("browser_lost", f"Gemini Web worker socket unavailable: {exc.__class__.__name__}", recoverable=True) from exc
        try:
            writer.write(raw)
            await asyncio.wait_for(writer.drain(), timeout=self.timeout_s)
            line = await asyncio.wait_for(reader.readline(), timeout=self.timeout_s)
        except (OSError, asyncio.TimeoutError) as exc:
            raise DriverError("browser_lost", f"Gemini Web worker disconnected during {cmd}", recoverable=True) from exc
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
        if not line or len(line) > MAX_IPC_BYTES:
            raise DriverError("browser_lost", "Empty or oversized response from Gemini Web worker", recoverable=True)
        try:
            resp = json.loads(line.decode("utf-8"))
        except ValueError as exc:
            raise DriverError("ipc_invalid_response", "Invalid JSON from Gemini Web worker") from exc
        if not isinstance(resp, dict):
            raise DriverError("ipc_invalid_response", "Malformed response from Gemini Web worker")
        if not resp.get("ok"):
            raise DriverError(
                str(resp.get("error_code") or "worker_error"),
                str(resp.get("error_message") or "Worker rejected command"),
            )
        return resp.get("result") or {}

    async def preflight(self) -> dict[str, Any]:
        return await self._rpc("preflight")

    async def spawn(self, marker: str, text: str) -> Observation:
        return observation_from_dict(await self._rpc("spawn", {"marker": marker, "text": text}))

    async def reopen(self, thread_ref: str, marker: str) -> Observation:
        return observation_from_dict(await self._rpc("reopen", {"thread_ref": thread_ref, "marker": marker}))

    async def observe(self, thread_ref: str) -> Observation:
        return observation_from_dict(await self._rpc("observe", {"thread_ref": thread_ref}))

    async def instruct(self, thread_ref: str, turn_ref: str, text: str) -> Observation:
        return observation_from_dict(await self._rpc("instruct", {"thread_ref": thread_ref, "turn_ref": turn_ref, "text": text}))

    async def stop(self, thread_ref: str, turn_ref: str) -> Observation:
        return observation_from_dict(await self._rpc("stop", {"thread_ref": thread_ref, "turn_ref": turn_ref}))

    async def release(self, thread_ref: str) -> dict[str, Any]:
        return await self._rpc("release", {"thread_ref": thread_ref})
