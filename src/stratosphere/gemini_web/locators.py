"""Versioned, region-scoped accessible locators and origin validation for Gemini Apps Web Tasks.

All interactive controls are scoped to trusted UI regions (main composer / task header)
outside model output, plaintext, and embedded web previews so malicious assistant text
containing fake buttons or controls can never match.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlsplit

LOCATOR_VERSION = "2026-12-17.en-US.v1"
ALLOWED_GEMINI_ORIGIN = "https://gemini.google.com"


@dataclass(frozen=True)
class LocatorSpec:
    """Accessible locator scoped to a trusted region outside model output."""

    region: str
    role: str
    name: str
    exclude_inside: tuple[str, ...] = (
        "[data-gemini-region='assistant-output']",
        "[data-gemini-region='web-preview']",
        "[data-gemini-region='thought-trace']",
    )


DEFAULT_LOCATORS: dict[str, LocatorSpec] = {
    "task_mode_toggle": LocatorSpec(region="main [data-gemini-region='composer']", role="button", name="Task"),
    "composer_input": LocatorSpec(region="main [data-gemini-region='composer']", role="textbox", name="Enter a prompt"),
    "submit_button": LocatorSpec(region="main [data-gemini-region='composer']", role="button", name="Submit"),
    "stop_button": LocatorSpec(region="main [data-gemini-region='composer']", role="button", name="Stop"),
    "task_status_chip": LocatorSpec(region="main [data-gemini-region='task-header']", role="status", name="Task status"),
    "task_work_panel": LocatorSpec(region="main [data-gemini-region='task-work']", role="region", name="Task work"),
    "user_turns": LocatorSpec(region="main [data-gemini-region='thread']", role="article", name="User turn"),
    "final_answer": LocatorSpec(region="main [data-gemini-region='thread']", role="article", name="Final answer"),
}


def validate_thread_origin(
    url: str,
    *,
    allow_local_fixture: bool = False,
    fixture_root: Optional[str] = None,
) -> str:
    """Validate that a thread locator targets the exact https://gemini.google.com origin.

    Rejects arbitrary caller-supplied URLs, redirects to other hosts, HTTP, embedded
    credentials, fragments, and whitespace. Permits file:// URLs strictly under
    fixture_root only when allow_local_fixture=True for offline tests.
    """
    if not isinstance(url, str) or not url.strip():
        raise ValueError("empty thread locator")
    raw = url.strip()
    if any(c.isspace() for c in raw) or "#" in raw:
        raise ValueError("thread locator contains whitespace or fragment")
    parts = urlsplit(raw)
    if parts.username is not None or parts.password is not None:
        raise ValueError("thread locator must not contain embedded credentials")

    if allow_local_fixture and parts.scheme == "file":
        if fixture_root and not parts.path.startswith(fixture_root):
            raise ValueError("fixture locator escapes allowed fixture root")
        return raw

    if parts.scheme != "https" or (parts.hostname or "").lower() != "gemini.google.com":
        raise ValueError("thread locator must use exact origin https://gemini.google.com")
    if parts.port not in (None, 443):
        raise ValueError("thread locator must use standard HTTPS port")
    return raw
