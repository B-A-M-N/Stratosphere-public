"""Single-owner local Playwright/Chrome worker for Gemini Apps Web Tasks.

- ONLY module in Stratosphere that imports Playwright (lazy import).
- Enforces exclusive OS profile lock (fcntl.flock) on a mode-0700 dedicated profile dir.
- Serves bounded, schema-validated JSON commands over a same-user 0600 Unix socket
  verified with SO_PEERCRED.
- Binds one browser page per active thread (bounded by max_pages, default 1).
- Releases mutation lock during waits so Stop remains responsive.
- Scopes all clicks to trusted UI regions outside assistant output and web previews;
  missing or ambiguous matches fail closed with `ui_changed` before any side effect.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
from pathlib import Path
import socket
from typing import Any, Optional

from .driver import DriverError, Observation
from .ipc import (
    MAX_IPC_BYTES,
    observation_to_dict,
    validate_ipc_request,
    verify_peer_uid,
)
from .locators import DEFAULT_LOCATORS, LOCATOR_VERSION, LocatorSpec, validate_thread_origin


class ProfileLockError(DriverError):
    """Raised when another worker already owns the dedicated browser profile."""


def acquire_profile_lock(profile_dir: Path) -> int:
    profile_dir = Path(profile_dir).resolve()
    profile_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(profile_dir, 0o700)
    lock_path = profile_dir / ".profile.lock"
    fd = os.open(str(lock_path), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(fd)
        raise ProfileLockError("profile_locked", "Dedicated Gemini Web profile is already owned by another worker") from exc
    return fd


def release_profile_lock(fd: Optional[int]) -> None:
    if fd is not None:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


async def _find_unique_scoped(page: Any, spec: LocatorSpec) -> Any:
    """Find exactly ONE matching accessible element inside the trusted region.

    Fails closed with `ui_changed` on 0 or >1 matches (never picks first/positional).
    """
    region = page.locator(spec.region)
    if await region.count() != 1:
        raise DriverError("ui_changed", f"Trusted region '{spec.region}' missing or ambiguous")
    target = region.get_by_role(spec.role, name=spec.name)
    count = await target.count()
    if count != 1:
        raise DriverError("ui_changed", f"Expected 1 '{spec.role}:{spec.name}' in '{spec.region}', found {count}")
    return target.first


class PlaywrightTaskWorker:
    """Single-owner Playwright/Chrome browser worker implementing TaskDriver operations."""

    def __init__(
        self,
        profile_dir: Path,
        *,
        entry_url: str = "https://gemini.google.com/app",
        channel: str = "chrome",
        headless: bool = False,
        max_pages: int = 1,
        allow_local_fixture: bool = False,
        fixture_root: Optional[str] = None,
        locators: Optional[dict[str, LocatorSpec]] = None,
    ):
        self.profile_dir = Path(profile_dir).resolve()
        self.entry_url = validate_thread_origin(
            entry_url,
            allow_local_fixture=allow_local_fixture,
            fixture_root=fixture_root,
        )
        self.channel = channel
        self.headless = headless
        self.max_pages = max(1, int(max_pages))
        self.allow_local_fixture = allow_local_fixture
        self.fixture_root = fixture_root
        self.locators = locators or DEFAULT_LOCATORS

        self._lock_fd: Optional[int] = None
        self._mutation_lock = asyncio.Lock()
        self._pw: Any = None
        self._context: Any = None
        self._pages: dict[str, Any] = {}

    async def start(self) -> None:
        self._lock_fd = acquire_profile_lock(self.profile_dir)
        try:
            from playwright.async_api import async_playwright  # type: ignore[import-not-found]
        except ImportError as exc:
            release_profile_lock(self._lock_fd)
            self._lock_fd = None
            raise DriverError(
                "playwright_unavailable",
                "Playwright is not installed in this Python interpreter (use /usr/bin/python3 worker).",
            ) from exc

        self._pw = await async_playwright().start()
        self._context = await self._pw.chromium.launch_persistent_context(
            str(self.profile_dir),
            channel=self.channel,
            headless=self.headless,
            chromium_sandbox=True,
        )

    async def close(self) -> None:
        for page in list(self._pages.values()):
            try:
                await page.close()
            except Exception:
                pass
        self._pages.clear()
        if self._context is not None:
            try:
                await self._context.close()
            except Exception:
                pass
            self._context = None
        if self._pw is not None:
            try:
                await self._pw.stop()
            except Exception:
                pass
            self._pw = None
        release_profile_lock(self._lock_fd)
        self._lock_fd = None

    async def _extract_observation(self, page: Any, thread_ref: str) -> Observation:
        # Validate current URL origin on every observation (fail closed on unexpected redirect)
        validate_thread_origin(
            page.url,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        status_el = await _find_unique_scoped(page, self.locators["task_status_chip"])
        status_text = (await status_el.inner_text()).strip().lower()
        work_el = page.locator(self.locators["task_work_panel"].region)
        has_work_panel = (await work_el.count()) == 1

        if not has_work_panel:
            return Observation(
                thread_ref=thread_ref,
                phase="ui_changed",
                turn_ref=None,
                error_code="task_ui_missing",
                error_message="Task work panel absent; possible downgrade to plain chat",
            )

        phase_map = {
            "in progress": "running",
            "running": "running",
            "needs attention": "needs_attention",
            "approval required": "needs_attention",
            "ready": "completed",
            "completed": "completed",
            "stopped": "stopped",
            "cancelled": "stopped",
            "failed": "failed",
        }
        phase = phase_map.get(status_text, "ui_changed")

        # Extract final answer strictly from trusted final-answer region (never thought/tool/preview)
        ans_locator = page.locator("main [data-gemini-region='thread'] [data-gemini-region='final-answer']")
        answer: Optional[str] = None
        turn_ref: Optional[str] = None
        if await ans_locator.count() >= 1:
            last_ans = ans_locator.last
            turn_ref = await last_ans.get_attribute("data-turn-ref")
            text_val = (await last_ans.inner_text()).strip()
            answer = text_val or None

        terminal_evidence: Optional[str] = None
        if phase == "completed":
            if not answer:
                return Observation(
                    thread_ref=thread_ref,
                    phase="result_unavailable",
                    turn_ref=turn_ref,
                    error_code="ready_without_answer",
                    error_message="Task status is Ready but no final assistant answer is present",
                )
            terminal_evidence = f"status:{status_text}|turn:{turn_ref or 'none'}"
        elif phase == "stopped":
            terminal_evidence = f"status:{status_text}|stopped_confirmed"

        return Observation(
            thread_ref=thread_ref,
            phase=phase,
            turn_ref=turn_ref,
            answer=answer if phase == "completed" else None,
            partial_text=answer if phase != "completed" else None,
            terminal_evidence=terminal_evidence,
        )

    async def preflight(self) -> dict[str, Any]:
        return {
            "worker_alive": self._context is not None,
            "locator_version": LOCATOR_VERSION,
            "max_pages": self.max_pages,
            "active_pages": len(self._pages),
            "channel": self.channel,
            "allow_local_fixture": self.allow_local_fixture,
        }

    async def spawn(self, marker: str, text: str) -> Observation:
        async with self._mutation_lock:
            if self._context is None:
                raise DriverError("browser_lost", "Browser worker not started", recoverable=True)
            if len(self._pages) >= self.max_pages:
                raise DriverError("worker_capacity_reached", f"Maximum active pages ({self.max_pages}) reached")
            page = await self._context.new_page()
            await page.goto(self.entry_url, wait_until="domcontentloaded")
            task_btn = await _find_unique_scoped(page, self.locators["task_mode_toggle"])
            await task_btn.click()
            composer = await _find_unique_scoped(page, self.locators["composer_input"])
            await composer.fill(f"[{marker}] {text}")
            submit_btn = await _find_unique_scoped(page, self.locators["submit_button"])
            await submit_btn.click()
            thread_ref = validate_thread_origin(
                page.url,
                allow_local_fixture=self.allow_local_fixture,
                fixture_root=self.fixture_root,
            )
            self._pages[thread_ref] = page
            return await self._extract_observation(page, thread_ref)

    async def reopen(self, thread_ref: str, marker: str) -> Observation:
        validated = validate_thread_origin(
            thread_ref,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        async with self._mutation_lock:
            if self._context is None:
                raise DriverError("browser_lost", "Browser worker not started", recoverable=True)
            page = self._pages.get(validated)
            if page is None:
                if len(self._pages) >= self.max_pages:
                    raise DriverError("worker_capacity_reached", f"Maximum active pages ({self.max_pages}) reached")
                page = await self._context.new_page()
                await page.goto(validated, wait_until="domcontentloaded")
                self._pages[validated] = page
            # Verify marker appears in a user-authored turn (never inside assistant output!)
            user_turns = page.locator("main [data-gemini-region='thread'] [data-gemini-region='user-turn']")
            matched = False
            for idx in range(await user_turns.count()):
                txt = await user_turns.nth(idx).inner_text()
                if marker in txt:
                    matched = True
                    break
            if not matched:
                raise DriverError("reopen_marker_missing", "Submitted user marker not found in bound thread")
            return await self._extract_observation(page, validated)

    async def observe(self, thread_ref: str) -> Observation:
        validated = validate_thread_origin(
            thread_ref,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        page = self._pages.get(validated)
        if page is None:
            raise DriverError("page_not_bound", "Thread page is not currently open; call reopen first", recoverable=True)
        return await self._extract_observation(page, validated)

    async def instruct(self, thread_ref: str, turn_ref: str, text: str) -> Observation:
        validated = validate_thread_origin(
            thread_ref,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        async with self._mutation_lock:
            page = self._pages.get(validated)
            if page is None:
                raise DriverError("page_not_bound", "Thread page is not bound", recoverable=True)
            composer = await _find_unique_scoped(page, self.locators["composer_input"])
            await composer.fill(text)
            submit_btn = await _find_unique_scoped(page, self.locators["submit_button"])
            await submit_btn.click()
            return await self._extract_observation(page, validated)

    async def stop(self, thread_ref: str, turn_ref: str) -> Observation:
        validated = validate_thread_origin(
            thread_ref,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        async with self._mutation_lock:
            page = self._pages.get(validated)
            if page is None:
                raise DriverError("page_not_bound", "Thread page is not bound", recoverable=True)
            stop_btn = await _find_unique_scoped(page, self.locators["stop_button"])
            await stop_btn.click()
            return await self._extract_observation(page, validated)

    async def release(self, thread_ref: str) -> dict[str, Any]:
        validated = validate_thread_origin(
            thread_ref,
            allow_local_fixture=self.allow_local_fixture,
            fixture_root=self.fixture_root,
        )
        async with self._mutation_lock:
            page = self._pages.pop(validated, None)
            if page is not None:
                await page.close()
            return {"released": True, "thread_ref": validated}


class UnixSocketWorkerServer:
    """Serves a TaskDriver over a same-user 0600 Unix domain socket with SO_PEERCRED checks."""

    def __init__(self, driver: Any, socket_path: Path):
        self.driver = driver
        self.socket_path = Path(socket_path)
        self._server: Optional[asyncio.AbstractServer] = None

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            sock = writer.get_extra_info("socket")
            if sock is not None:
                verify_peer_uid(sock)
            raw = await asyncio.wait_for(reader.readline(), timeout=15.0)
            if not raw or len(raw) > MAX_IPC_BYTES:
                raise DriverError("ipc_invalid_request", "Empty or oversized IPC frame")
            payload = json.loads(raw.decode("utf-8"))
            cmd, args = validate_ipc_request(payload)
            if cmd == "preflight":
                res = await self.driver.preflight()
            elif cmd == "spawn":
                res = observation_to_dict(await self.driver.spawn(args["marker"], args["text"]))
            elif cmd == "reopen":
                res = observation_to_dict(await self.driver.reopen(args["thread_ref"], args["marker"]))
            elif cmd == "observe":
                res = observation_to_dict(await self.driver.observe(args["thread_ref"]))
            elif cmd == "instruct":
                res = observation_to_dict(await self.driver.instruct(args["thread_ref"], args["turn_ref"], args["text"]))
            elif cmd == "stop":
                res = observation_to_dict(await self.driver.stop(args["thread_ref"], args["turn_ref"]))
            elif cmd == "release":
                res = await self.driver.release(args["thread_ref"])
            else:
                raise DriverError("ipc_command_disallowed", f"Disallowed command {cmd}")
            out = {"ok": True, "result": res}
        except DriverError as exc:
            out = {"ok": False, "error_code": exc.code, "error_message": exc.message}
        except Exception as exc:
            out = {"ok": False, "error_code": "worker_internal_error", "error_message": exc.__class__.__name__}
        try:
            writer.write((json.dumps(out, separators=(",", ":")) + "\n").encode("utf-8"))
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def start(self) -> None:
        self.socket_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.socket_path.parent, 0o700)
        if self.socket_path.exists():
            self.socket_path.unlink()
        self._server = await asyncio.start_unix_server(self._handle_client, path=str(self.socket_path))
        os.chmod(self.socket_path, 0o600)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        if self.socket_path.exists():
            try:
                self.socket_path.unlink()
            except OSError:
                pass
