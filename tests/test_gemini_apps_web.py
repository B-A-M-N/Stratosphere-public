"""Comprehensive offline failure-injection, IPC, profile-lock, and lifecycle tests for Gemini Apps Web."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import stat
from typing import Any, Optional

import pytest

from stratosphere.adapters.gemini_apps_web import GeminiAppsWebAdapter
from stratosphere.credentials import CredentialStore
from stratosphere.gemini_web.driver import DriverError, Observation
from stratosphere.gemini_web.ipc import (
    UnixSocketTaskDriver,
    socket_path_for_profile,
    validate_ipc_request,
)
from stratosphere.gemini_web.locators import validate_thread_origin
from stratosphere.gemini_web.worker import (
    ProfileLockError,
    UnixSocketWorkerServer,
    acquire_profile_lock,
    release_profile_lock,
)
from stratosphere.models import (
    AuthRequest,
    NativeOperationRequest,
    OperationStatus,
    Provider,
    SendRequest,
)
from stratosphere.registry import Registry


class _FakeTaskDriver:
    """Deterministic fake TaskDriver implementing the exact TaskDriver protocol."""

    def __init__(self):
        self.preflight_result: dict[str, Any] = {
            "auth_ok": True,
            "automation_blocked": False,
            "extra_usage_off": True,
            "quota_ok": True,
            "account_label": "owner@example.com",
            "source": "driver",
        }
        self.spawn_calls: list[tuple[str, str]] = []
        self.instruct_calls: list[tuple[str, str, str]] = []
        self.stop_calls: list[tuple[str, str]] = []
        self.reopen_calls: list[tuple[str, str]] = []
        self.release_calls: list[str] = []
        self.next_spawn: Optional[Any] = None
        self.next_observe: Optional[Any] = None
        self.next_instruct: Optional[Any] = None
        self.next_stop: Optional[Any] = None
        self.next_reopen: Optional[Any] = None
        self.counter = 0

    async def preflight(self) -> dict[str, Any]:
        if isinstance(self.preflight_result, Exception):
            raise self.preflight_result
        return dict(self.preflight_result)

    async def spawn(self, marker: str, text: str) -> Observation:
        self.spawn_calls.append((marker, text))
        if isinstance(self.next_spawn, Exception):
            exc = self.next_spawn
            self.next_spawn = None
            raise exc
        if isinstance(self.next_spawn, Observation):
            obs = self.next_spawn
            self.next_spawn = None
            return obs
        self.counter += 1
        return Observation(
            thread_ref=f"https://gemini.google.com/app/task-{self.counter}",
            phase="running",
            turn_ref=f"turn-{self.counter}",
            account_label="owner@example.com",
        )

    async def reopen(self, thread_ref: str, marker: str) -> Observation:
        self.reopen_calls.append((thread_ref, marker))
        if isinstance(self.next_reopen, Exception):
            exc = self.next_reopen
            self.next_reopen = None
            raise exc
        if isinstance(self.next_reopen, Observation):
            obs = self.next_reopen
            self.next_reopen = None
            return obs
        return Observation(thread_ref=thread_ref, phase="running", turn_ref="turn-reopened")

    async def observe(self, thread_ref: str) -> Observation:
        if isinstance(self.next_observe, Exception):
            exc = self.next_observe
            self.next_observe = None
            raise exc
        if isinstance(self.next_observe, Observation):
            obs = self.next_observe
            self.next_observe = None
            return obs
        return Observation(thread_ref=thread_ref, phase="running", turn_ref="turn-1")

    async def instruct(self, thread_ref: str, turn_ref: str, text: str) -> Observation:
        self.instruct_calls.append((thread_ref, turn_ref, text))
        if isinstance(self.next_instruct, Exception):
            exc = self.next_instruct
            self.next_instruct = None
            raise exc
        if isinstance(self.next_instruct, Observation):
            obs = self.next_instruct
            self.next_instruct = None
            return obs
        return Observation(thread_ref=thread_ref, phase="running", turn_ref=f"{turn_ref}-next")

    async def stop(self, thread_ref: str, turn_ref: str) -> Observation:
        self.stop_calls.append((thread_ref, turn_ref))
        if isinstance(self.next_stop, Exception):
            exc = self.next_stop
            self.next_stop = None
            raise exc
        if isinstance(self.next_stop, Observation):
            obs = self.next_stop
            self.next_stop = None
            return obs
        return Observation(
            thread_ref=thread_ref,
            phase="stopped",
            turn_ref=turn_ref,
            partial_text="partial output",
            terminal_evidence="status:stopped|confirmed",
        )

    async def release(self, thread_ref: str) -> dict[str, Any]:
        self.release_calls.append(thread_ref)
        return {"released": True, "thread_ref": thread_ref}


def _enroll_web(tmp_path, driver, *, alias="gweb-main", opt_in=True):
    reg = Registry(db_path=tmp_path / "gw.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = GeminiAppsWebAdapter(
        reg,
        creds,
        driver_factory=lambda _c: driver,
        profiles_base_dir=tmp_path / "profiles",
    )
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.GEMINI_APPS_WEB,
                alias=alias,
                credentials={
                    "profile_ref": alias,
                    "opt_in_enabled": opt_in,
                    "expected_account_label": "owner@example.com",
                },
            )
        )
    )
    assert auth.success and auth.verified is False
    ag = asyncio.run(ad.discover_agents(auth.account_id))[0]
    return reg, creds, ad, auth.account_id, ag.agent_id


def test_preflight_gates_block_submit_with_zero_clicks_but_allow_status_and_stop(tmp_path):
    drv = _FakeTaskDriver()
    reg, creds, ad, acct, ag_id = _enroll_web(tmp_path, drv, opt_in=True)

    # 1. Cost gate (extra_usage_off != True) -> REJECTED_BEFORE_DISPATCH, ZERO spawns!
    drv.preflight_result["extra_usage_off"] = False
    r_cost = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="hi", idempotency_key="k-cost")))
    assert r_cost.accepted is False
    assert r_cost.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value
    assert r_cost.remote_status == "cost_unverified"
    assert len(drv.spawn_calls) == 0

    # 2. Quota exhausted -> ZERO spawns!
    drv.preflight_result["extra_usage_off"] = True
    drv.preflight_result["quota_exhausted"] = True
    r_q = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="hi", idempotency_key="k-quota")))
    assert r_q.remote_status == "quota_exhausted"
    assert len(drv.spawn_calls) == 0

    # 3. Auth required / automation blocked -> ZERO spawns!
    drv.preflight_result["quota_exhausted"] = False
    drv.preflight_result["automation_blocked"] = True
    r_ab = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="hi", idempotency_key="k-ab")))
    assert r_ab.remote_status == "automation_blocked"
    assert len(drv.spawn_calls) == 0

    # 4. Now allow spawn, then re-enable cost block -> safe status and Stop MUST STILL WORK!
    drv.preflight_result["automation_blocked"] = False
    r_ok = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="work", idempotency_key="k-ok")))
    assert r_ok.accepted is True and r_ok.status == OperationStatus.DELIVERY_OBSERVED.value

    drv.preflight_result["extra_usage_off"] = False
    st_res = asyncio.run(ad.get_result(ag_id, r_ok.local_request_id))
    assert st_res.status == OperationStatus.DELIVERY_OBSERVED.value

    stop_res = asyncio.run(ad.cancel_operation(ag_id, r_ok.local_request_id))
    assert stop_res.status == OperationStatus.CANCELLED.value
    assert stop_res.remote_status == "stopped"
    assert stop_res.remote_metadata["partial_text"] == "partial output"
    reg.close()


def test_opt_in_disabled_by_default_and_channel_validation(tmp_path):
    drv = _FakeTaskDriver()
    reg, creds, ad, acct, ag_id = _enroll_web(tmp_path, drv, opt_in=False)

    # Disabled by default blocks generic routing
    r = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="hi", idempotency_key="k1")))
    assert r.accepted is False and r.error_code == "provider_disabled_opt_in"
    assert len(drv.spawn_calls) == 0

    # Invalid channel / missing idempotency key rejected
    r_bad_ch = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="chat", content="hi", idempotency_key="k2", qualification_mode=True)))
    assert r_bad_ch.error_code == "invalid_channel"
    r_no_idem = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="hi", qualification_mode=True)))
    assert r_no_idem.error_code == "missing_idempotency_key"
    # Spawn rejects conversation_id / target_local_request_id
    r_bad_sp = asyncio.run(
        ad.send(SendRequest(agent_id=ag_id, channel="spawn", conversation_id="gweb-x", content="hi", idempotency_key="k3", qualification_mode=True))
    )
    assert r_bad_sp.error_code == "invalid_spawn_target"
    reg.close()


def test_failure_injections_browser_loss_races_redirects_and_origin_guards(tmp_path):
    drv = _FakeTaskDriver()
    reg, creds, ad, acct, ag_id = _enroll_web(tmp_path, drv, opt_in=True)

    # 1. Wrong account after redirect -> reconcile_required
    drv.next_spawn = Observation(
        thread_ref="https://gemini.google.com/app/task-wrong",
        phase="running",
        turn_ref="t1",
        account_label="other@example.com",
    )
    r_wrong = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="x", idempotency_key="k-wrong-acct")))
    assert r_wrong.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert r_wrong.error_code == "account_mismatch"

    # 2. Invalid non-gemini.google.com origin -> reconcile_required
    drv.next_spawn = Observation(thread_ref="https://evil.example/app/task-1", phase="running", turn_ref="t1")
    r_evil = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="x", idempotency_key="k-evil-orig")))
    assert r_evil.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert r_evil.error_code == "missing_thread_binding"

    # 3. Browser loss BEFORE/DURING submit -> INDETERMINATE_DELIVERY / reconcile_required
    drv.next_spawn = DriverError("browser_lost", "worker crashed during submit", recoverable=True)
    r_loss = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="x", idempotency_key="k-loss-pre")))
    assert r_loss.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert r_loss.remote_status == "reconcile_required"

    # 4. Normal spawn, then browser loss AFTER submit -> preserves last known state with stale=True (NOT failed!)
    r_live = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="compute", idempotency_key="k-live")))
    assert r_live.status == OperationStatus.DELIVERY_OBSERVED.value

    drv.next_observe = DriverError("browser_lost", "socket gone", recoverable=True)
    res_stale = asyncio.run(ad.get_result(ag_id, r_live.local_request_id))
    assert res_stale.status == OperationStatus.DELIVERY_OBSERVED.value
    assert res_stale.remote_metadata["stale"] is True
    assert res_stale.remote_metadata["stale_reason"] == "browser_lost"

    # 5. Ready without answer -> result_unavailable (NOT completed!)
    drv.next_observe = Observation(thread_ref="https://gemini.google.com/app/task-1", phase="completed", turn_ref="t1", answer=None)
    res_no_ans = asyncio.run(ad.get_result(ag_id, r_live.local_request_id))
    assert res_no_ans.status == OperationStatus.DELIVERY_OBSERVED.value
    assert res_no_ans.remote_status == "result_unavailable"

    # 6. Needs attention -> DELIVERY_OBSERVED / needs_attention
    drv.next_observe = Observation(thread_ref="https://gemini.google.com/app/task-1", phase="needs_attention", turn_ref="t1")
    res_attn = asyncio.run(ad.get_result(ag_id, r_live.local_request_id))
    assert res_attn.status == OperationStatus.DELIVERY_OBSERVED.value
    assert res_attn.remote_status == "needs_attention"

    # 7. Stop click WITHOUT terminal evidence stays cancel_requested (NOT cancelled!)
    drv.next_stop = Observation(thread_ref="https://gemini.google.com/app/task-1", phase="stopped", turn_ref="t1", terminal_evidence=None)
    res_uncertain_stop = asyncio.run(ad.cancel_operation(ag_id, r_live.local_request_id))
    assert res_uncertain_stop.status == OperationStatus.DELIVERY_OBSERVED.value
    assert res_uncertain_stop.remote_status == "cancel_requested"

    # 8. Completion wins stop race!
    drv.next_stop = Observation(
        thread_ref="https://gemini.google.com/app/task-1",
        phase="completed",
        turn_ref="t1",
        answer="42",
        terminal_evidence="status:ready|turn:t1",
    )
    res_race_win = asyncio.run(ad.cancel_operation(ag_id, r_live.local_request_id))
    assert res_race_win.status == OperationStatus.RESPONSE_RECEIVED.value
    assert res_race_win.reply == "42"

    # 9. Steer race: unexpected follow-up started -> blocks further mutations pending reconciliation
    r_steer_base = asyncio.run(ad.send(SendRequest(agent_id=ag_id, channel="spawn", content="multi-step", idempotency_key="k-st-base")))
    drv.next_instruct = Observation(
        thread_ref="https://gemini.google.com/app/task-2",
        phase="running",
        turn_ref="t2",
        extra_metadata={"unexpected_followup_started": True},
    )
    r_steer_bad = asyncio.run(
        ad.send(
            SendRequest(
                agent_id=ag_id,
                channel="steer",
                conversation_id=r_steer_base.conversation_id,
                target_local_request_id=r_steer_base.local_request_id,
                content="change format",
                idempotency_key="k-st-race",
            )
        )
    )
    assert r_steer_bad.accepted is False
    assert r_steer_bad.error_code == "steer_created_unexpected_followup"
    assert reg.get_gemini_web_worker(r_steer_base.conversation_id)["reconcile_required"] == 1
    reg.close()


def test_unix_socket_ipc_peercred_allowlist_and_profile_lock(tmp_path):
    # 1. Exclusive OS profile lock rejects second owner
    pdir = tmp_path / "profile-lock-test"
    fd = acquire_profile_lock(pdir)
    try:
        assert stat.S_IMODE(os.stat(pdir).st_mode) == 0o700
        with pytest.raises(ProfileLockError):
            acquire_profile_lock(pdir)
    finally:
        release_profile_lock(fd)

    # 2. IPC schema rejects forbidden commands (evaluate, raw selector, navigate, shell)
    for bad in [
        {"cmd": "evaluate", "args": {"js": "alert(1)"}},
        {"cmd": "shell", "args": {"sh": "id"}},
        {"cmd": "navigate", "args": {"url": "https://evil.example"}},
        {"cmd": "spawn", "args": {"marker": "m", "text": "t", "selector": "button"}},
    ]:
        with pytest.raises(DriverError):
            validate_ipc_request(bad)

    # 3. Origin validation enforces exact https://gemini.google.com
    assert validate_thread_origin("https://gemini.google.com/app/abc") == "https://gemini.google.com/app/abc"
    for bad_url in [
        "http://gemini.google.com/app/abc",
        "https://evil.google.com/app/abc",
        "https://user:pass@gemini.google.com/app/abc",
        "https://gemini.google.com:8443/app/abc",
        "file:///etc/passwd",
    ]:
        with pytest.raises(ValueError):
            validate_thread_origin(bad_url)

    # 4. Live same-user Unix socket IPC round-trip (mode 0600 + SO_PEERCRED)
    async def _run_ipc():
        sock_path = socket_path_for_profile("ipc-test", runtime_dir=tmp_path / "run")
        drv = _FakeTaskDriver()
        srv = UnixSocketWorkerServer(drv, sock_path)
        await srv.start()
        try:
            assert stat.S_IMODE(os.stat(sock_path).st_mode) == 0o600
            client = UnixSocketTaskDriver(sock_path)
            pf = await client.preflight()
            assert pf["extra_usage_off"] is True
            obs = await client.spawn("ST-IPC1", "hello over unix socket")
            assert obs.phase == "running" and obs.thread_ref.startswith("https://gemini.google.com/")
        finally:
            await srv.stop()

    asyncio.run(_run_ipc())
