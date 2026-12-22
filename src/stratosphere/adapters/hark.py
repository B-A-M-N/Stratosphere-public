"""Hark adapter — concrete Beeper Desktop API v1 RCS/Google Messages transport (STS-R8-005)."""

from __future__ import annotations

from ..models import Capability, CapabilityManifest, Provider, QualificationStatus, SupportLevel, VERIFIED_DISPATCH_STATES
from .messaging_bridge import BeeperMessagingAdapter


class HarkAdapter(BeeperMessagingAdapter):
    provider = "hark"
    provider_enum = Provider.HARK
    allowed_beeper_networks = ("google messages", "rcs", "android sms", "gmessages")
    account_prefix = "hark-"
    agent_prefix = "hark-"
    agent_display_name = "Hark"

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        acc = self.registry.get_account(ag.account_id) if ag else None
        t = self._get_transport(ag.account_id) if ag else None
        verified = bool(t is not None and acc and acc.verification_status in VERIFIED_DISPATCH_STATES)
        s = SupportLevel.EMULATED if verified else SupportLevel.UNKNOWN
        q = QualificationStatus.IMPLEMENTED_NOT_LIVE if verified else QualificationStatus.UNVERIFIED
        return CapabilityManifest(
            provider=Provider.HARK,
            agent_id=agent_id,
            capabilities=[
                Capability(
                    name="account_authenticate",
                    support=SupportLevel.EMULATED,
                    qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE,
                    notes="Direct Beeper Desktop API v1 (/v1/chats/{chatID}) bound to Hark RCS / Google Messages chat.",
                ),
                Capability(name="send_message", support=s, qualification=q, notes="Via Beeper Desktop API POST /v1/chats/{chatID}/messages."),
                Capability(name="response_retrieval", support=s, qualification=q, notes="Sender/chat-verified Beeper message polling with durable single-unresolved-op admission."),
                Capability(name="conversation_history", support=s, qualification=q, notes="Via Beeper Desktop API GET /v1/chats/{chatID}/messages."),
                Capability(name="event_streaming", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
                Capability(name="attachments", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
                Capability(name="execution_control", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            ],
        )
