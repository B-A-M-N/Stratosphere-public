"""Driver protocol and observation data model for Gemini Apps Web Tasks."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional, Protocol


class DriverError(RuntimeError):
    """Sanitized, typed error raised by a TaskDriver or worker IPC layer."""

    def __init__(self, code: str, message: str, *, recoverable: bool = False):
        super().__init__(message)
        self.code = code
        self.message = message
        self.recoverable = recoverable


@dataclass(frozen=True)
class Observation:
    """Structured observation returned by a TaskDriver operation."""

    thread_ref: Optional[str]
    phase: str
    turn_ref: Optional[str]
    answer: Optional[str] = None
    terminal_evidence: Optional[str] = None
    partial_text: Optional[str] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    source: str = "driver"
    account_label: Optional[str] = None
    extra_metadata: Optional[dict[str, Any]] = None


class TaskDriver(Protocol):
    async def preflight(self) -> dict[str, Any]: ...
    async def spawn(self, marker: str, text: str) -> Observation: ...
    async def reopen(self, thread_ref: str, marker: str) -> Observation: ...
    async def observe(self, thread_ref: str) -> Observation: ...
    async def instruct(self, thread_ref: str, turn_ref: str, text: str) -> Observation: ...
    async def stop(self, thread_ref: str, turn_ref: str) -> Observation: ...
    async def release(self, thread_ref: str) -> dict[str, Any]: ...
