"""Owner-enrolled Python project runner, one goal through tests/review/repair, never merge."""
from __future__ import annotations

import argparse
import ipaddress
import io
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tarfile
import tempfile
from urllib.parse import urlsplit

from .completion import run_to_completion
from .coordinator import AgentRoster, PilotCoordinator, StratosphereHttpBackend
from .queue import PilotQueue
from .relay_once import read_relay_token


def trusted_path(repo: Path, raw: str) -> str:
    parts = raw.split("/")
    if not raw or any(not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", p) for p in parts):
        raise ValueError("path must identify a regular project file")
    p = repo
    for part in parts:
        p = p / part
        if p.is_symlink():
            raise ValueError("symlink paths are not eligible")
    if not p.is_file():
        raise ValueError("path must identify a regular project file")
    return raw


def loopback_origin(url: str) -> str:
    origin = urlsplit(url)
    if (origin.scheme != "http" or origin.username or origin.password or origin.path not in ("", "/")
            or origin.query or origin.fragment or not origin.hostname or not origin.port):
        raise ValueError("use an explicit loopback HTTP origin and port")
    if not ipaddress.ip_address(origin.hostname).is_loopback:
        raise ValueError("Stratosphere dispatch must stay on loopback")
    return url


class SandboxProjectCoordinator(PilotCoordinator):
    """Run the owner-pinned tests on a committed snapshot, without host auth or network."""

    def __init__(self, *, tests: tuple[str, ...], **kwargs):
        super().__init__(**kwargs)
        self.tests = tests

    def _run_acceptance_checks(self, commit_sha: str) -> dict:
        # bwrap never receives a checkout containing .git, untracked files or user secrets.
        with tempfile.TemporaryDirectory(prefix="stratosphere-test-") as tmp:
            blob = subprocess.check_output(
                ["git", "archive", "--format=tar", commit_sha], cwd=self.repo_dir, timeout=30,
            )
            with tarfile.open(fileobj=io.BytesIO(blob), mode="r:") as archive:
                archive.extractall(tmp, filter="data")
            command = [
                "/usr/bin/bwrap", "--unshare-all", "--die-with-parent", "--new-session",
                "--cap-drop", "ALL", "--clearenv", "--setenv", "HOME", "/tmp",
                "--setenv", "PATH", "/usr/bin", "--setenv", "PYTHONDONTWRITEBYTECODE", "1",
                "--ro-bind", "/usr", "/usr", "--ro-bind", "/lib", "/lib",
                "--ro-bind", "/lib64", "/lib64", "--proc", "/proc", "--dev", "/dev",
                "--tmpfs", "/tmp", "--ro-bind", tmp, "/project", "--chdir", "/project",
                "--", "/usr/bin/python3", "-m", "pytest", "-q", "-p", "no:cacheprovider",
                "--", *self.tests,
            ]
            p = subprocess.run(command, text=True, capture_output=True, timeout=60)
            if p.returncode != 0 and (
                p.returncode != 1 or (p.stderr or "").startswith("bwrap:")
                or " failed" not in (p.stdout or "")
            ):
                raise RuntimeError("acceptance sandbox or test infrastructure failed")
            return {
                "command": "bwrap isolated pytest " + " ".join(self.tests),
                "commit_sha": commit_sha, "exit_code": p.returncode,
                "passed": p.returncode == 0, "output_tail": ((p.stdout or "") or (p.stderr or ""))[-600:],
            }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, required=True)
    p.add_argument("--base", required=True, help="Full commit SHA from owner-approved source")
    p.add_argument("--workdir", type=Path, required=True, help="New private directory for records and branches")
    p.add_argument("--run-id", required=True)
    p.add_argument("--goal", required=True)
    p.add_argument("--allow-file", action="append", required=True)
    p.add_argument("--test", action="append", required=True, help="Tracked Python test file; cannot be edited")
    p.add_argument("--max-attempts", type=int, default=3)
    p.add_argument("--base-url", default="http://127.0.0.1:8799")
    p.add_argument("--coordinator-agent", required=True)
    p.add_argument("--proposer-agent", required=True)
    p.add_argument("--reviewer-agent", required=True)
    p.add_argument("--muse-thread-id", required=True)
    auth = p.add_mutually_exclusive_group(required=True)
    auth.add_argument("--token-fd", type=int)
    auth.add_argument("--token-file", type=Path)
    a = p.parse_args(argv)
    if not re.fullmatch(r"[0-9a-f]{40}", a.base):
        p.error("base must be a full Git commit")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", a.run_id):
        p.error("invalid run ID")
    if not 1 <= a.max_attempts <= 5:
        p.error("max-attempts must be 1..5")
    if len({a.coordinator_agent, a.proposer_agent, a.reviewer_agent}) != 3:
        p.error("three separate authorized agent bindings are required")
    url = loopback_origin(a.base_url)
    source = a.repo.resolve(strict=True)
    workdir = a.workdir.resolve()
    if workdir == source or source in workdir.parents:
        p.error("workdir must be outside the original repository")
    # Import only the approved commit tree. Do not copy repository config, aliases, hooks or history.
    bundle = subprocess.check_output(
        ["git", "-C", str(source), "archive", "--format=tar", a.base], timeout=30,
    )
    old_mask = os.umask(0o077)
    try:
        workdir.mkdir(mode=0o700)
        repo = workdir / "project"
        repo.mkdir()
        with tarfile.open(fileobj=io.BytesIO(bundle), mode="r:") as archive:
            archive.extractall(repo, filter="data")
    finally:
        os.umask(old_mask)

    allowed = [trusted_path(repo, x) for x in a.allow_file]
    tests = tuple(trusted_path(repo, x) for x in a.test)
    if set(allowed) & set(tests):
        p.error("acceptance tests cannot be in the edit scope")
    for path in allowed:
        file = repo / path
        if file.stat().st_size > 32_768 or not stat.S_ISREG(file.stat().st_mode):
            p.error("editable files must be regular UTF-8 text up to 32 KiB each")
        file.read_text(encoding="utf-8")
    if len(allowed) > 8:
        p.error("at most eight editable files per run")
    def git(*args: str) -> None:
        subprocess.run(["git", "-c", "core.hooksPath=/dev/null", *args], cwd=repo, check=True,
                       capture_output=True, timeout=30)
    git("init", "--template=", "-b", "main")
    git("config", "user.name", "Stratosphere")
    git("config", "user.email", "stratosphere@localhost")
    git("config", "core.hooksPath", "/dev/null")
    git("add", "-f", "--", ".")
    git("commit", "--no-gpg-sign", "-m", "Stratosphere: imported owner-pinned source")
    from stratosphere.client import StratosphereClient
    token = read_relay_token(token_fd=a.token_fd, token_file=a.token_file)
    queue = PilotQueue(workdir / "project.db")
    try:
        queue.enqueue_task(a.run_id, "Owner-enrolled project task", a.goal, allowed)
        queue.record_event(a.run_id, "coordinator", "source_pinned", details={"source_commit": a.base})
        c = SandboxProjectCoordinator(
            repo_dir=repo, tests=tests, queue=queue,
            backend=StratosphereHttpBackend(StratosphereClient(base_url=url, token=token, timeout=90.0)),
            roster=AgentRoster(a.coordinator_agent, a.proposer_agent, a.reviewer_agent),
            muse_thread_id=a.muse_thread_id, require_muse_fresh_id=True,
            require_reviewer_echo=True, handoff_mode="receipt",
        )
        result = run_to_completion(c, a.run_id, attempts_dir=workdir / "attempts", max_attempts=a.max_attempts)
        print(json.dumps({
            "status": result["status"], "reviewed_commit": result["reviewed_commit"],
            "patch_sha256": result["patch_sha256"], "error": result["error_message"],
        }))
        return 0 if result["status"] == "awaiting_owner_merge_approval" else 1
    finally:
        queue.close()


if __name__ == "__main__":
    raise SystemExit(main())
