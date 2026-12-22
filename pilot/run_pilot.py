"""Standalone runner for the disposable project pilot.

Usage (local fixture dry-run, sends ZERO live provider messages):
    .venv-dots-bridge/bin/python -m pilot.run_pilot --mode fixture

Usage (against local Stratosphere HTTP API with a narrowly scoped dispatch token):
    .venv-dots-bridge/bin/python -m pilot.run_pilot --mode stratosphere \\
        --base-url http://127.0.0.1:8799 \\
        --scoped-token "$STRATOSPHERE_PILOT_TOKEN" \\
        --coordinator-agent <doobie_agent_id> \\
        --proposer-agent <muse_agent_id> \\
        --reviewer-agent <second_dot_agent_id>
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from .coordinator import AgentRoster, FixtureTransportBackend, PilotCoordinator, StratosphereHttpBackend
from .queue import PilotQueue


def create_disposable_fixture_repo(repo_dir: Path) -> str:
    """Create a tiny self-contained git repository with one deliberate bug + failing test."""
    repo_dir.mkdir(parents=True, exist_ok=True)
    (repo_dir / "calculator.py").write_text(
        '"""Tiny disposable pilot fixture."""\n\n\ndef add(a: int, b: int) -> int:\n    return a - b  # deliberate bug\n',
        encoding="utf-8",
    )
    (repo_dir / "test_calculator.py").write_text(
        "from calculator import add\n\n\ndef test_add():\n    assert add(2, 3) == 5\n",
        encoding="utf-8",
    )

    def git(*args: str) -> str:
        proc = subprocess.run(
            ["git", *args],
            cwd=str(repo_dir),
            text=True,
            capture_output=True,
            check=True,
        )
        return proc.stdout.strip()

    git("init", "-b", "main")
    git("config", "commit.gpgsign", "false")
    if not subprocess.run(["git", "config", "user.email"], cwd=str(repo_dir), capture_output=True, text=True).stdout.strip():
        git("config", "user.email", "pilot@local.invalid")
        git("config", "user.name", "Stratosphere Pilot")
    git("add", "calculator.py", "test_calculator.py")
    git("commit", "--no-gpg-sign", "-m", "chore: initial disposable fixture")
    return git("rev-parse", "HEAD")


FIXTURE_VALID_DIFF = """Here is the proposed unified diff (text-only):
```diff
--- a/calculator.py
+++ b/calculator.py
@@ -2,4 +2,4 @@
 
 
 def add(a: int, b: int) -> int:
-    return a - b  # deliberate bug
+    return a + b
```
"""


def build_fixture_backend(roster: AgentRoster) -> FixtureTransportBackend:
    return FixtureTransportBackend(
        {
            roster.coordinator_agent_id: lambda _c, corr: f"COORDINATOR_ACK ({corr}): tracking task.",
            roster.proposer_agent_id: lambda _c, _corr: FIXTURE_VALID_DIFF,
            roster.reviewer_agent_id: lambda _c, corr: f"VERDICT: APPROVE\nReviewed {corr}: diff is minimal, scoped to calculator.py, and tests pass.",
        }
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the Stratosphere disposable project pilot.")
    parser.add_argument("--mode", choices=["fixture", "stratosphere"], default="fixture")
    parser.add_argument("--run-id", default="pilot-task-001", help="Fresh unique run/task ID")
    parser.add_argument("--workdir", type=Path, default=None, help="Directory for disposable repo + queue DB")
    parser.add_argument("--base-url", default="http://127.0.0.1:8799")
    parser.add_argument("--token-file", type=Path, default=None, help="Mode-0600 file carrying st_tok_*")
    parser.add_argument("--token-fd", type=int, default=None, help="Protected FD carrying st_tok_*")
    parser.add_argument("--scoped-token", default="", help="Deprecated; prefer --token-file or --token-fd")
    parser.add_argument("--coordinator-agent", default="fixture-doobie")
    parser.add_argument("--proposer-agent", default="fixture-muse")
    parser.add_argument("--reviewer-agent", default="fixture-dot-2")
    parser.add_argument("--muse-thread-id", default=None, help="Authorized Muse thread ID")
    parser.add_argument("--handoff-receipt", action="store_true", help="Use strict live handoff receipt mode")
    parser.add_argument("--owner-approve", action="store_true", help="Explicitly approve local merge after review")
    parser.add_argument("--max-attempts", type=int, default=None, help="Opt in to bounded fixture repairs (1..5)")
    args = parser.parse_args(argv)
    if args.max_attempts is not None and (
        args.mode != "fixture" or args.owner_approve or not 1 <= args.max_attempts <= 5
    ):
        parser.error("bounded completion requires fixture mode, 1..5 attempts, and no merge approval")

    tmp_ctx = tempfile.TemporaryDirectory(prefix="stratosphere-pilot-") if args.workdir is None else None
    workdir = args.workdir if args.workdir is not None else Path(tmp_ctx.name)
    try:
        repo_dir = workdir / "disposable-repo"
        queue_db = workdir / "pilot-queue.db"
        create_disposable_fixture_repo(repo_dir)
        queue = PilotQueue(queue_db)
        try:
            roster = AgentRoster(
                coordinator_agent_id=args.coordinator_agent,
                proposer_agent_id=args.proposer_agent,
                reviewer_agent_id=args.reviewer_agent,
            )
            if args.mode == "fixture":
                backend = build_fixture_backend(roster)
            else:
                from .relay_once import read_relay_token

                token = (
                    args.scoped_token
                    if args.scoped_token.startswith("st_tok_")
                    else read_relay_token(token_fd=args.token_fd, token_file=args.token_file)
                )
                from stratosphere.client import StratosphereClient

                backend = StratosphereHttpBackend(
                    StratosphereClient(base_url=args.base_url, token=token, timeout=90.0)
                )

            task_id = args.run_id
            queue.enqueue_task(
                task_id=task_id,
                title="Fix add() in calculator.py",
                description="calculator.add currently subtracts instead of adding. Fix add(a, b) so test_calculator.py passes.",
                allowed_paths=["calculator.py"],
            )
            use_receipt_mode = args.handoff_receipt or (args.mode == "stratosphere")
            coord = PilotCoordinator(
                repo_dir=repo_dir,
                queue=queue,
                backend=backend,
                roster=roster,
                muse_thread_id=args.muse_thread_id,
                require_muse_fresh_id=use_receipt_mode,
                require_reviewer_echo=use_receipt_mode,
                handoff_mode="receipt" if use_receipt_mode else "kickoff",
            )
            if args.max_attempts is None:
                result = coord.run_task(task_id, timeout_s=180)
            else:
                from .completion import run_to_completion

                result = run_to_completion(
                    coord, task_id, attempts_dir=workdir / "attempts",
                    max_attempts=args.max_attempts, timeout_s=180,
                )
                print(json.dumps({"task": result, "events": queue.list_events(task_id)}, indent=2))
                return 0 if result["status"] == "awaiting_owner_merge_approval" else 1
            if args.owner_approve and result["status"] == "awaiting_owner_merge_approval":
                result = coord.owner_approve_and_complete(
                    task_id,
                    expected_commit=result["reviewed_commit"],
                    owner_approval_note="cli_owner_approved",
                )
            print(json.dumps({"task": result, "events": queue.list_events(task_id)}, indent=2))
            return 0 if result["status"] in ("awaiting_owner_merge_approval", "changes_requested", "completed") else 1
        finally:
            queue.close()
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
