"""Core domain models for Stratosphere."""

from __future__ import annotations

from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class SupportLevel(str, Enum):
    NATIVE = "native"
    EMULATED = "emulated"
    UNSUPPORTED = "unsupported"
    UNKNOWN = "unknown"
    DEGRADED = "degraded"


class QualificationStatus(str, Enum):
    VERIFIED_LIVE = "verified_live"
    IMPLEMENTED_NOT_LIVE = "implemented_not_live_qualified"
    DOCUMENTED_BY_PROVIDER = "documented_by_provider"
    REPORTED_BY_THIRD_PARTY = "reported_by_third_party"
    UNVERIFIED = "unverified"


class Provider(str, Enum):
    OPENAI_DOTS = "openai-dots"
    META_MUSE = "meta-muse"
    POKE = "poke"
    HARK = "hark"
    FASHO = "fasho"
    GEMINI_SPARK = "gemini-spark"
    INSTINCT = "instinct"
    GOOGLE_GENAI_INTERACTIONS = "google-genai-interactions"
    GEMINI_APPS_WEB = "gemini-apps-web"


class VerificationState(str, Enum):
    REGISTERED = "registered"
    CONFIGURED = "configured"
    BRIDGE_AUTHENTICATED = "bridge_authenticated"
    SUBSCRIPTION_VERIFIED = "subscription_verified"
    AGENT_RESPONSE_VERIFIED = "agent_response_verified"
    DEGRADED = "degraded"
    DISABLED = "disabled"
    REVOKED = "revoked"


VERIFIED_DISPATCH_STATES = frozenset({
    VerificationState.SUBSCRIPTION_VERIFIED.value,
    VerificationState.AGENT_RESPONSE_VERIFIED.value,
})


class OperationStatus(str, Enum):
    PENDING_DISPATCH = "pending_dispatch"
    REJECTED_BEFORE_DISPATCH = "rejected_before_dispatch"
    UNSUPPORTED = "unsupported"
    QUEUED_BY_BRIDGE = "queued_by_bridge"
    DELIVERY_OBSERVED = "delivery_observed"
    RESPONSE_RECEIVED = "response_received"
    DEFINITIVELY_FAILED = "definitively_failed"
    INDETERMINATE_DELIVERY = "indeterminate_delivery"
    ABANDONED_LOCAL = "abandoned_local"
    CANCELLED = "cancelled"
    REVOKED = "revoked"


class AccountIdentity(BaseModel):
    account_id: str
    provider: Provider
    alias: Optional[str] = None
    external_account_id: Optional[str] = None
    workspace_id: Optional[str] = None
    display_name: Optional[str] = None
    enrolled_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    credential_ref: Optional[str] = None  # keyring/secret store reference, never value
    verification_status: str = VerificationState.CONFIGURED.value
    binding_id: Optional[str] = None
    bridge_instance_id: Optional[str] = None
    verified_at: Optional[datetime] = None


class AgentIdentity(BaseModel):
    agent_id: str
    provider: Provider
    account_id: str
    native_agent_id: Optional[str] = None
    display_name: Optional[str] = None
    capabilities: Optional["CapabilityManifest"] = None


class Capability(BaseModel):
    name: str
    support: SupportLevel = SupportLevel.UNKNOWN
    qualification: QualificationStatus = QualificationStatus.UNVERIFIED
    notes: Optional[str] = None


class CapabilityManifest(BaseModel):
    provider: Provider
    agent_id: str
    capabilities: list[Capability] = Field(default_factory=list)
    generated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def get(self, name: str) -> Optional[Capability]:
        for c in self.capabilities:
            if c.name == name:
                return c
        return None


class ConversationIdentity(BaseModel):
    conversation_id: str
    agent_id: str
    provider: Provider
    account_id: str
    native_conversation_id: Optional[str] = None
    title: Optional[str] = None


class Message(BaseModel):
    message_id: str
    conversation_id: str
    agent_id: str
    account_id: str
    provider: Provider
    role: str  # user | agent | system
    content: str
    native_message_id: Optional[str] = None
    attachments: list[str] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    correlation_id: Optional[str] = None


class SendRequest(BaseModel):
    agent_id: str
    account_id: Optional[str] = None
    conversation_id: Optional[str] = None
    target_local_request_id: Optional[str] = None
    channel: Optional[str] = None
    content: str
    attachments: list[str] = Field(default_factory=list)
    correlation_id: Optional[str] = None
    idempotency_key: Optional[str] = None
    wait: bool = False
    timeout_s: int = 60
    qualification_mode: bool = False
    allow_override_unresolved: bool = False


class SendReceipt(BaseModel):
    local_request_id: str
    provider: Provider
    account_id: str
    agent_id: str
    conversation_id: Optional[str] = None
    target_local_request_id: Optional[str] = None
    channel: Optional[str] = None
    bridge_request_id: Optional[str] = None
    bridge_event_id: Optional[str] = None
    native_message_id: Optional[str] = None
    native_execution_id: Optional[str] = None
    remote_interaction_id: Optional[str] = None
    remote_environment_id: Optional[str] = None
    previous_interaction_id: Optional[str] = None
    remote_status: Optional[str] = None
    remote_metadata: Optional[dict[str, Any]] = None
    correlation_id: Optional[str] = None
    idempotency_key: Optional[str] = None
    accepted: bool = False
    provider_acknowledged: bool = False
    observed_activation: bool = False
    queued: bool = False
    status: str = OperationStatus.PENDING_DISPATCH.value
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    reply: Optional[str] = None


class OperationResult(BaseModel):
    local_request_id: str
    provider: Provider
    account_id: str
    agent_id: str
    status: str
    bridge_request_id: Optional[str] = None
    bridge_event_id: Optional[str] = None
    native_message_id: Optional[str] = None
    remote_interaction_id: Optional[str] = None
    remote_environment_id: Optional[str] = None
    previous_interaction_id: Optional[str] = None
    remote_status: Optional[str] = None
    remote_metadata: Optional[dict[str, Any]] = None
    channel: Optional[str] = None
    conversation_id: Optional[str] = None
    correlation_id: Optional[str] = None
    delivery_status: Optional[str] = None
    reply_status: Optional[str] = None
    reply: Optional[str] = None
    correlation_strength: Optional[str] = None
    responses: list[dict[str, Any]] = Field(default_factory=list)
    error_code: Optional[str] = None
    error_message: Optional[str] = None


class VerifyResult(BaseModel):
    account_id: str
    provider: Provider
    verified: bool = False
    verification_status: str = VerificationState.CONFIGURED.value
    external_account_id: Optional[str] = None
    binding_id: Optional[str] = None
    challenge_request_id: Optional[str] = None
    challenge_reply: Optional[str] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    details: dict[str, Any] = Field(default_factory=dict)


class AgentHealth(BaseModel):
    agent_id: str
    provider: Provider
    account_id: str
    connected: bool = False
    status: str = "unknown"
    last_seen: Optional[datetime] = None
    details: dict[str, Any] = Field(default_factory=dict)


class AgentEvent(BaseModel):
    event_id: str
    category: str
    provider: Provider
    account_id: str
    agent_id: str
    conversation_id: Optional[str] = None
    native_event_id: Optional[str] = None
    correlation_id: Optional[str] = None
    payload: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class NativeOperationRequest(BaseModel):
    agent_id: str
    account_id: Optional[str] = None
    operation: str
    params: dict[str, Any] = Field(default_factory=dict)


class NativeOperationResult(BaseModel):
    success: bool
    operation: str
    data: Optional[Any] = None
    error: Optional[str] = None
    native_id: Optional[str] = None


class AuthRequest(BaseModel):
    provider: Provider
    alias: str
    credentials: dict[str, Any] = Field(default_factory=dict)
    interactive: bool = True


class AuthResult(BaseModel):
    success: bool
    account_id: Optional[str] = None
    provider: Provider
    identity: Optional[AccountIdentity] = None
    verified: bool = False
    error: Optional[str] = None
    error_code: Optional[str] = None
    requires_interaction: bool = False
    interaction_hint: Optional[str] = None


class HistoryRequest(BaseModel):
    agent_id: str
    account_id: Optional[str] = None
    conversation_id: Optional[str] = None
    limit: int = 50
    cursor: Optional[str] = None


class MessagePage(BaseModel):
    messages: list[Message] = Field(default_factory=list)
    next_cursor: Optional[str] = None
    total: Optional[int] = None


class ConversationRequest(BaseModel):
    agent_id: str
    account_id: Optional[str] = None
    limit: int = 50
    cursor: Optional[str] = None


class ConversationPage(BaseModel):
    conversations: list[ConversationIdentity] = Field(default_factory=list)
    next_cursor: Optional[str] = None


class EventSubscription(BaseModel):
    agent_id: str
    account_id: Optional[str] = None
    conversation_id: Optional[str] = None
    categories: list[str] = Field(default_factory=list)
    cursor: Optional[str] = None


AgentIdentity.model_rebuild()
ConversationIdentity.model_rebuild()
CapabilityManifest.model_rebuild()
