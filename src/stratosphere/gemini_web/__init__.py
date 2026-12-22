"""Isolated browser driver, locators, IPC, and worker for Gemini Apps Web Tasks."""

from .driver import DriverError, Observation, TaskDriver
from .ipc import ALLOWED_COMMANDS, UnixSocketTaskDriver, validate_ipc_request
from .locators import DEFAULT_LOCATORS, LOCATOR_VERSION, validate_thread_origin

__all__ = [
    "ALLOWED_COMMANDS",
    "DEFAULT_LOCATORS",
    "DriverError",
    "LOCATOR_VERSION",
    "Observation",
    "TaskDriver",
    "UnixSocketTaskDriver",
    "validate_ipc_request",
    "validate_thread_origin",
]
