"""Strict text-only unified diff validation and scratch-branch application."""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath
import re
import subprocess


class PatchGuardError(ValueError):
    """Raised when a proposed diff is malformed or violates allowed-path policy."""


_DIFF_FENCE_RE = re.compile(r"```(?:diff|patch)?\s*\n(.*?)```", re.DOTALL)


def extract_unified_diff(reply_text: str) -> str:
    """Extract a unified diff from a text-only agent reply without executing anything."""
    if not isinstance(reply_text, str) or not reply_text.strip():
        raise PatchGuardError("empty_reply")
    m = _DIFF_FENCE_RE.search(reply_text)
    candidate = m.group(1) if m else reply_text
    lines = candidate.splitlines()
    start_idx = None
    for idx, line in enumerate(lines):
        if line.startswith("diff --git ") or line.startswith("--- a/"):
            start_idx = idx
            break
    if start_idx is None:
        raise PatchGuardError("no_unified_diff_found")
    diff_text = "\n".join(lines[start_idx:]).rstrip() + "\n"
    if "+++ b/" not in diff_text or "@@" not in diff_text:
        raise PatchGuardError("incomplete_unified_diff")
    return diff_text


def _normalize_rel_path(raw: str) -> str:
    cleaned = raw.strip().split("\t", 1)[0].strip()
    if cleaned.startswith(("a/", "b/")):
        cleaned = cleaned[2:]
    if cleaned.startswith("/") or "\\" in cleaned:
        raise PatchGuardError(f"disallowed_absolute_or_windows_path:{cleaned}")
    p = PurePosixPath(cleaned)
    if ".." in p.parts or str(p) in ("", "."):
        raise PatchGuardError(f"path_traversal_detected:{cleaned}")
    return str(p)


def extract_touched_paths(diff_text: str) -> list[str]:
    touched: set[str] = set()
    for line in diff_text.splitlines():
        if line.startswith("diff --git "):
            parts = line.split()
            if len(parts) >= 4:
                touched.add(_normalize_rel_path(parts[2]))
                touched.add(_normalize_rel_path(parts[3]))
        elif line.startswith("--- ") or line.startswith("+++ "):
            target = line[4:].strip().split("\t", 1)[0].strip()
            if target == "/dev/null":
                continue
            touched.add(_normalize_rel_path(target))
    if not touched:
        raise PatchGuardError("diff_touches_no_files")
    return sorted(touched)


def validate_diff_paths(diff_text: str, allowed_paths: list[str]) -> list[str]:
    allowed_norm = {_normalize_rel_path(p) for p in allowed_paths}
    touched = extract_touched_paths(diff_text)
    disallowed = [p for p in touched if p not in allowed_norm]
    if disallowed:
        raise PatchGuardError(f"path_outside_allowed_scope:{','.join(disallowed)}")
    return touched


def _git(repo_dir: Path, *args: str, input_text: str | None = None) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=str(repo_dir),
        input=input_text,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise PatchGuardError(f"git_{args[0]}_failed:{proc.stderr.strip()[:200]}")
    return proc.stdout.strip()


def apply_patch_on_scratch_branch(
    repo_dir: Path,
    task_id: str,
    diff_text: str,
    allowed_paths: list[str],
) -> tuple[str, str, str, str]:
    """Validate and apply diff strictly on a dedicated scratch branch (never main, never push).

    Returns (scratch_branch, base_commit, scratch_commit, patch_sha256).
    """
    touched = validate_diff_paths(diff_text, allowed_paths)
    base_commit = _git(repo_dir, "rev-parse", "HEAD")
    scratch_branch = f"pilot/{task_id}"

    _git(repo_dir, "checkout", "-B", scratch_branch, base_commit)
    _git(repo_dir, "apply", "--check", "-", input_text=diff_text)
    _git(repo_dir, "apply", "-", input_text=diff_text)
    _git(repo_dir, "add", "--", *touched)
    _git(repo_dir, "commit", "--no-gpg-sign", "-m", f"pilot({task_id}): apply proposed patch on scratch branch")
    scratch_commit = _git(repo_dir, "rev-parse", "HEAD")
    patch_sha256 = hashlib.sha256(diff_text.encode("utf-8")).hexdigest()
    return scratch_branch, base_commit, scratch_commit, patch_sha256
