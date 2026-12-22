"""Registry persistence, generation fencing, reconciliation, and cascade tests for Gemini Apps Web."""

from __future__ import annotations

from stratosphere.models import AccountIdentity, AgentIdentity, OperationStatus, Provider
from stratosphere.registry import Registry


def _seed(reg: Registry, acct: str = "acc-gw-1", agent: str = "ag-gw-1") -> None:
    reg.upsert_account(AccountIdentity(account_id=acct, provider=Provider.GEMINI_APPS_WEB, alias=acct))
    reg.upsert_agent(AgentIdentity(agent_id=agent, provider=Provider.GEMINI_APPS_WEB, account_id=acct, display_name=acct))


def test_gemini_web_spawn_steer_continue_idempotency_and_generation_fencing(tmp_path):
    reg = Registry(db_path=tmp_path / "gw_reg.db")
    _seed(reg)

    # 1. Atomic spawn reservation
    st, info = reg.reserve_gemini_web_spawn(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        profile_ref="prof-1",
        conversation_id="gweb-1",
        local_request_id="req-1",
        command_id="cmd-1",
        idempotency_key="idem-spawn-1",
        payload_fingerprint="fp-spawn-1",
        marker="ST-AAA111",
    )
    assert st == "reserved" and info["generation"] == 1

    # Duplicate idempotency key with same fingerprint returns duplicate; conflicting fingerprint fails
    st_dup, dup_info = reg.reserve_gemini_web_spawn(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        profile_ref="prof-1",
        conversation_id="gweb-other",
        local_request_id="req-other",
        command_id="cmd-other",
        idempotency_key="idem-spawn-1",
        payload_fingerprint="fp-spawn-1",
        marker="ST-OTHER",
    )
    assert st_dup == "duplicate" and dup_info["operation"]["local_request_id"] == "req-1"

    st_conf, _ = reg.reserve_gemini_web_spawn(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        profile_ref="prof-1",
        conversation_id="gweb-other2",
        local_request_id="req-other2",
        command_id="cmd-other2",
        idempotency_key="idem-spawn-1",
        payload_fingerprint="fp-DIFFERENT",
        marker="ST-OTHER2",
    )
    assert st_conf == "idempotency_conflict"

    # Bind thread locator and mark running
    assert reg.record_gemini_web_observation(
        "req-1",
        operation_status=OperationStatus.DELIVERY_OBSERVED.value,
        remote_status="running",
        phase="running",
        restricted_thread_locator="https://gemini.google.com/app/thread-1",
        thread_fingerprint="tfp-1",
        turn_anchor="turn-1",
        command_id="cmd-1",
        command_state="completed",
    )

    # 2. Steer reserves command on active run WITHOUT creating a new run
    st_steer, steer_info = reg.reserve_gemini_web_steer(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        conversation_id="gweb-1",
        target_local_request_id="req-1",
        command_id="cmd-steer-1",
        idempotency_key="idem-steer-1",
        payload_fingerprint="fp-steer-1",
    )
    assert st_steer == "reserved"
    assert steer_info["local_request_id"] == "req-1"
    assert len(reg.list_gemini_web_runs(conversation_id="gweb-1")) == 1

    # Continue MUST be rejected while req-1 is still active
    st_cont_early, _ = reg.reserve_gemini_web_continue(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        conversation_id="gweb-1",
        target_local_request_id="req-1",
        new_local_request_id="req-2",
        command_id="cmd-cont-early",
        idempotency_key="idem-cont-early",
        payload_fingerprint="fp-cont-early",
        marker="ST-BBB222",
    )
    assert st_cont_early == "run_in_progress"

    # 3. Complete req-1 -> completion-wins race rule protects against late stop!
    assert reg.record_gemini_web_observation(
        "req-1",
        operation_status=OperationStatus.RESPONSE_RECEIVED.value,
        remote_status="completed",
        phase="completed",
        reply_text="42",
        terminal_evidence_digest="dig-1",
    )
    assert not reg.record_gemini_web_observation(
        "req-1",
        operation_status=OperationStatus.CANCELLED.value,
        remote_status="stopped",
        phase="stopped",
    )
    assert reg.get_operation("req-1")["status"] == OperationStatus.RESPONSE_RECEIVED.value
    assert reg.get_operation("req-1")["reply_text"] == "42"

    # 4. Continue creates generation 2 with new local_request_id while req-1 stays immutable
    st_cont, cont_info = reg.reserve_gemini_web_continue(
        account_id="acc-gw-1",
        agent_id="ag-gw-1",
        conversation_id="gweb-1",
        target_local_request_id="req-1",
        new_local_request_id="req-2",
        command_id="cmd-cont-1",
        idempotency_key="idem-cont-1",
        payload_fingerprint="fp-cont-1",
        marker="ST-BBB222",
    )
    assert st_cont == "reserved" and cont_info["generation"] == 2
    assert reg.get_operation("req-1")["reply_text"] == "42"

    # Stale cancel for completed generation 1 returns already_terminal (zero clicks)
    c_stale, _ = reg.mark_gemini_web_cancel_requested("req-1", account_id="acc-gw-1", agent_id="ag-gw-1")
    assert c_stale == "already_terminal"

    # Release blocked while req-2 is active, allowed once req-2 completes, and results stay queryable
    rel_early, _ = reg.release_gemini_web_worker("gweb-1", account_id="acc-gw-1", agent_id="ag-gw-1")
    assert rel_early == "run_in_progress"

    reg.record_gemini_web_observation(
        "req-2",
        operation_status=OperationStatus.RESPONSE_RECEIVED.value,
        remote_status="completed",
        phase="completed",
        reply_text="53",
        terminal_evidence_digest="dig-2",
    )
    rel_ok, _ = reg.release_gemini_web_worker("gweb-1", account_id="acc-gw-1", agent_id="ag-gw-1")
    assert rel_ok == "released"
    assert reg.get_operation("req-1")["reply_text"] == "42"
    assert reg.get_operation("req-2")["reply_text"] == "53"
    reg.close()


def test_gemini_web_restart_reconciliation_and_account_delete_cascade(tmp_path):
    reg = Registry(db_path=tmp_path / "gw_rec.db")
    _seed(reg, "acc-1", "ag-1")
    _seed(reg, "acc-2", "ag-2")

    reg.reserve_gemini_web_spawn(
        account_id="acc-1",
        agent_id="ag-1",
        profile_ref="p1",
        conversation_id="gweb-a1",
        local_request_id="req-a1",
        command_id="cmd-a1",
        idempotency_key="idem-a1",
        payload_fingerprint="fp-a1",
        marker="ST-A1",
    )
    reg.reserve_gemini_web_spawn(
        account_id="acc-2",
        agent_id="ag-2",
        profile_ref="p2",
        conversation_id="gweb-a2",
        local_request_id="req-a2",
        command_id="cmd-a2",
        idempotency_key="idem-a2",
        payload_fingerprint="fp-a2",
        marker="ST-A2",
    )

    # Simulate process restart while cmd-a1 was in 'send_started'
    affected = reg.reconcile_gemini_web_send_started("acc-1")
    assert len(affected) == 1
    assert reg.get_gemini_web_worker("gweb-a1")["reconcile_required"] == 1
    assert reg.get_operation("req-a1")["status"] == OperationStatus.INDETERMINATE_DELIVERY.value
    assert reg.get_operation("req-a1")["remote_status"] == "reconcile_required"

    # Deleting acc-1 cascades its workers/runs/commands without touching acc-2
    reg.delete_account("acc-1")
    assert reg.get_gemini_web_worker("gweb-a1") is None
    assert reg.get_gemini_web_run("req-a1") is None
    assert reg.get_gemini_web_command("acc-1", "idem-a1") is None
    assert reg.get_gemini_web_worker("gweb-a2") is not None
    reg.close()
