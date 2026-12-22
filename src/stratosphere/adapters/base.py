"""Adapter contract and base class."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import AsyncIterable, Optional

from ..models import (
    AccountIdentity,
    AgentEvent,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    CapabilityManifest,
    ConversationPage,
    ConversationRequest,
    EventSubscription,
    HistoryRequest,
    MessagePage,
    NativeOperationRequest,
    NativeOperationResult,
    OperationResult,
    SendReceipt,
    SendRequest,
    VerifyResult,
)


class AgentAdapter(ABC):
    provider: str

    @abstractmethod
    async def discover_accounts(self) -> list[AccountIdentity]:
        ...

    @abstractmethod
    async def authenticate(self, request: AuthRequest) -> AuthResult:
        ...

    @abstractmethod
    async def discover_agents(self, account_id: str) -> list[AgentIdentity]:
        ...

    @abstractmethod
    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ...

    @abstractmethod
    async def health(self, agent_id: str) -> AgentHealth:
        ...

    @abstractmethod
    async def send(self, request: SendRequest) -> SendReceipt:
        ...

    async def verify_account(
        self,
        account_id: str,
        *,
        run_challenge: bool = False,
        challenge_timeout_s: int = 30,
    ) -> VerifyResult:
        raise NotImplementedError("account verification not supported by this provider")

    async def get_result(self, agent_id: str, local_request_id: str) -> OperationResult:
        raise NotImplementedError("correlated result retrieval not supported by this provider")

    async def wait_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        timeout_s: int = 60,
        poll_interval_s: float = 0.5,
    ) -> OperationResult:
        raise NotImplementedError("bounded result wait not supported by this provider")

    async def cancel_operation(self, agent_id: str, local_request_id: str) -> OperationResult:
        raise NotImplementedError("remote cancellation not supported by this provider")

    async def history(self, request: HistoryRequest) -> MessagePage:
        raise NotImplementedError("history not supported")

    async def conversations(self, request: ConversationRequest) -> ConversationPage:
        raise NotImplementedError("conversations not supported")

    async def events(self, request: EventSubscription) -> AsyncIterable[AgentEvent]:
        raise NotImplementedError("events not supported")
        yield  # pragma: no cover

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        raise NotImplementedError("native operations not supported")
