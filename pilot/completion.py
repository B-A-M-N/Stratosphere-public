"""Bounded repair orchestration for the existing disposable Stratosphere pilot."""
from __future__ import annotations

import copy
import re
import subprocess
from pathlib import Path
from typing import Any

from .coordinator import PilotCoordinator

_FINAL_FIELDS = (
    "scratch_branch", "scratch_commit", "patch_sha256", "test_evidence",
    "review_verdict", "review_notes", "reviewed_commit",
)


def run_to_completion(
    coordinator: PilotCoordinator, task_id: str, *, attempts_dir: Path,
    max_attempts: int = 3, timeout_s: int = 120,
) -> dict[str, Any]:
    """Stop on approval, exhausted repair budget, or an ambiguous/invalid operation.

    Every candidate replaces the previous proposal against the same trusted base.
    The caller supplies the acceptance runner; live projects require isolation.
    """
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", task_id):
        raise ValueError("invalid task ID")
    if not 1 <= max_attempts <= 5:
        raise ValueError("max_attempts must be 1..5")
    queue = coordinator.queue
    task = queue.get_task(task_id)
    if task is None:
        raise ValueError("unknown task ID")
    if task["status"] != "queued":
        # Never blind replay after a worker crash or concurrent invocation.
        return task
    base = coordinator._git("rev-parse", "HEAD")
    if not queue.claim_queued_task(task_id, base):
        return queue.get_task(task_id)
    feedback: dict[str, Any] = {}
    prior_patch_digests: list[str] = []
    last: dict[str, Any] = {}

    for number in range(1, max_attempts + 1):
        child_id = f"{task_id}-try-{number}"
        checkout = attempts_dir.resolve() / child_id
        try:
            checkout.parent.mkdir(parents=True, exist_ok=True)
            subprocess.run(
                ["git", "-c", "core.hooksPath=/dev/null", "worktree", "add", "--detach", str(checkout), base],
                cwd=coordinator.repo_dir, check=True, capture_output=True, timeout=30,
            )
            queue.enqueue_task(child_id, task["title"], task["description"], task["allowed_paths"])
            queue.record_event(task_id, "coordinator", "attempt_started", details={
                "attempt_task_id": child_id, "base_commit": base,
            })
            attempt = copy.copy(coordinator)
            attempt.repo_dir = checkout
            last = attempt.run_task(child_id, timeout_s=timeout_s, repair_evidence=feedback)
            queue.record_event(task_id, "coordinator", "attempt_finished", details={
                "attempt_task_id": child_id, "status": last["status"],
                "patch_sha256": last["patch_sha256"], "error": last["error_message"],
            })
        except Exception as exc:
            # Any interrupted side effect must be reconciled by persisted child evidence.
            queue.record_event(task_id, "coordinator", "attempt_interrupted", details={
                "attempt_task_id": child_id, "error_type": type(exc).__name__,
            })
            return queue.update_task(task_id, status="blocked", error_message="attempt_interrupted_reconcile")
        fields = {key: last[key] for key in _FINAL_FIELDS}
        if last["status"] == "awaiting_owner_merge_approval":
            return queue.update_task(task_id, status=last["status"], **fields)
        repairable = (
            last["error_message"] in ("acceptance_checks_failed", "unchanged_candidate")
            or last["status"] == "changes_requested"
        )
        if not repairable:
            return queue.update_task(
                task_id, status="blocked", error_message=last["error_message"] or last["status"], **fields,
            )
        if last["error_message"] == "unchanged_candidate":
            feedback["unchanged_candidate"] = True
            continue
        if last["patch_sha256"]:
            prior_patch_digests.append(last["patch_sha256"])
        feedback = {
            "prior_patch_digests": prior_patch_digests[:],
            "prior_attempt": child_id,
            "patch_sha256": last["patch_sha256"],
            "test_output_tail": (last["test_evidence"] or {}).get("output_tail", ""),
            "review_findings": last["review_notes"] or "",
        }

    return queue.update_task(
        task_id, status="repair_budget_exhausted",
        error_message="no_approved_candidate", **fields,
    )
