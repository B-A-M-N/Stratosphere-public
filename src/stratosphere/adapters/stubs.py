"""Explicit research-stage adapters for providers lacking a verified inbound control API."""

from __future__ import annotations

from ..models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    Capability,
    CapabilityManifest,
    OperationStatus,
    Provider,
    QualificationStatus,
    SendReceipt,
    SendRequest,
    SupportLevel,
)
from .base import AgentAdapter

PROVIDER_RESEARCH_NOTES = {
    Provider.HARK: (
        "Hark (hark.com) is a cloud-browser CUA assistant with no published developer API, "
        "webhook, or custom MCP connector. See docs/provider-research-round6.md."
    ),
    Provider.FASHO: (
        "Product identification unresolved: no hosted personal AI agent named 'Fasho' was "
        "found across GitHub, PyPI, or Crosswalk. Requires owner-supplied product URL. "
        "See docs/provider-research-round6.md."
    ),
    Provider.GEMINI_SPARK: (
        "Gemini Spark supports outbound Custom Connected Apps (StreamableHTTP MCP), "
        "but exposes no inbound webhook or event-push API for unprompted remote activation. "
        "See docs/provider-research-round6.md."
    ),
}


class StubAdapter(AgentAdapter):
    def __init__(self, provider: Provider, registry, credentials):
        self.provider = provider.value
        self._provider_enum = provider
        self.registry = registry
        self.credentials = credentials

    async def discover_accounts(self):
        return self.registry.list_accounts(self._provider_enum)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        note = PROVIDER_RESEARCH_NOTES.get(self._provider_enum, f"{self.provider} integration is research-only.")
        return AuthResult(
            success=False,
            provider=self._provider_enum,
            error_code="provider_unsupported",
            error=note,
            requires_interaction=True,
            interaction_hint=note,
        )

    async def discover_agents(self, account_id: str):
        return []

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        note = PROVIDER_RESEARCH_NOTES.get(self._provider_enum, "Research stage — no programmatic transport verified.")
        caps = [
            Capability(name="send_message", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED, notes=note),
            Capability(name="response_retrieval", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED, notes=note),
            Capability(name="conversation_history", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED, notes=note),
            Capability(name="event_streaming", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED, notes=note),
        ]
        if self._provider_enum == Provider.GEMINI_SPARK:
            caps.append(
                Capability(
                    name="outbound_mcp_connectors",
                    support=SupportLevel.NATIVE,
                    qualification=QualificationStatus.DOCUMENTED_BY_PROVIDER,
                    notes="Consumer Gemini Spark supports adding custom StreamableHTTP MCP servers (outbound tool calls only).",
                )
            )
        return CapabilityManifest(provider=self._provider_enum, agent_id=agent_id, capabilities=caps)

    async def health(self, agent_id: str) -> AgentHealth:
        note = PROVIDER_RESEARCH_NOTES.get(self._provider_enum, "research_only")
        return AgentHealth(
            agent_id=agent_id,
            provider=self._provider_enum,
            account_id="",
            connected=False,
            status="unsupported",
            details={"reason": note},
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        note = PROVIDER_RESEARCH_NOTES.get(self._provider_enum, "Provider send is not supported.")
        return SendReceipt(
            local_request_id=self.registry.new_id("req-"),
            provider=self._provider_enum,
            account_id=request.account_id or "",
            agent_id=request.agent_id,
            accepted=False,
            status=OperationStatus.UNSUPPORTED.value,
            error_code="provider_unsupported",
            error_message=note,
        )
