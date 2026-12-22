"""OpenAI Dots adapter."""

from __future__ import annotations

import asyncio
import base64
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import time
from typing import Any, Callable, Optional
from urllib.parse import quote

import httpx

from ..credentials import CredentialGenerationConflictError

from ..models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    Capability,
    CapabilityManifest,
    NativeOperationRequest,
    NativeOperationResult,
    OperationResult,
    OperationStatus,
    Provider,
    QualificationStatus,
    SendReceipt,
    SendRequest,
    SupportLevel,
    VERIFIED_DISPATCH_STATES,
    VerificationState,
    VerifyResult,
)
from ..registry import DuplicateBindingError
from ..security import (
    SecurityValidationError,
    canonical_dots_binding_id,
    canonicalize_bridge_url,
    make_httpx_client,
    sanitize_error,
    validate_channel,
    validate_subscription_id,
)
from .base import AgentAdapter


class UnsupportedOperation(Exception):
    pass


class DefinitiveTransportError(Exception):
    """Remote rejected the request definitively (e.g., 4xx, schema/binding mismatch)."""

    def __init__(self, code: str, message: str, *, revoked: bool = False):
        super().__init__(message)
        self.code = code
        self.message = message
        self.revoked = revoked


class IndeterminateTransportError(Exception):
    """Transport outcome is ambiguous (e.g., timeout, network drop, 5xx)."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class DotsTransport:
    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        channel: str = "default",
        timeout: int = 60,
        idempotency_key: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> dict[str, Any]:
        raise UnsupportedOperation("no dots transport configured")

    async def get_message(self, account_id: str, request_id: str, timeout: int = 60) -> dict[str, Any]:
        raise UnsupportedOperation("no dots transport configured")

    async def list_responses(self, account_id: str, request_id: str, timeout: int = 60) -> dict[str, Any]:
        raise UnsupportedOperation("no dots transport configured")

    async def list_subscriptions(self, timeout: int = 10) -> list[dict[str, Any]]:
        raise UnsupportedOperation("no dots transport configured")

    async def health_check(self, timeout: int = 10) -> bool:
        return False


class NullDotsTransport(DotsTransport):
    async def send(
        self,
        account_id,
        agent_id,
        content,
        channel="default",
        timeout=60,
        idempotency_key=None,
        correlation_id=None,
    ):
        raise UnsupportedOperation("No Dots transport binding configured for this account.")

    async def get_message(self, account_id, request_id, timeout=60):
        raise UnsupportedOperation("No Dots transport binding configured for this account.")

    async def list_responses(self, account_id, request_id, timeout=60):
        raise UnsupportedOperation("No Dots transport binding configured for this account.")

    async def list_subscriptions(self, timeout=10):
        raise UnsupportedOperation("No Dots transport binding configured for this account.")

    async def health_check(self, timeout=10):
        return False


class HttpDotsTransport(DotsTransport):
    def __init__(
        self,
        base_url: str,
        api_key: str,
        consumer_id: str,
        subscription_id: str,
        channel: str = "default",
        *,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        self.base_url = canonicalize_bridge_url(base_url)
        self.api_key = api_key
        self.consumer_id = consumer_id
        self.subscription_id = validate_subscription_id(subscription_id)
        self.channel = validate_channel(channel)
        self._http_transport = http_transport

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.api_key}"}

    def _client(self, timeout: float) -> httpx.AsyncClient:
        return make_httpx_client(self.base_url, timeout=timeout, transport=self._http_transport)

    async def list_subscriptions(self, timeout: int = 10) -> list[dict[str, Any]]:
        try:
            async with self._client(timeout) as client:
                resp = await client.get("/api/subscriptions", headers=self._headers())
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("bridge_timeout", "Timed out querying bridge subscriptions")
        except httpx.HTTPError:
            raise IndeterminateTransportError("bridge_unreachable", "Failed to reach bridge subscriptions endpoint")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("bridge_unauthorized", "Bridge rejected API key", revoked=True)
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", "Bridge returned an unexpected redirect")
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(f"bridge_http_{resp.status_code}", f"Bridge rejected request (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"bridge_http_{resp.status_code}", f"Bridge server error (HTTP {resp.status_code})")

        try:
            data = resp.json()
        except Exception:
            raise DefinitiveTransportError("invalid_bridge_json", "Bridge returned non-JSON subscriptions response")
        if not isinstance(data, dict) or not isinstance(data.get("subscriptions"), list):
            raise DefinitiveTransportError("invalid_subscriptions_schema", "Bridge subscriptions payload missing list")
        subs: list[dict[str, Any]] = []
        for item in data["subscriptions"]:
            if isinstance(item, dict) and isinstance(item.get("id"), str) and isinstance(item.get("channel"), str):
                subs.append(item)
        return subs

    async def verify_binding(self, timeout: int = 10) -> dict[str, Any]:
        """Verify bridge auth AND expected subscription/channel via GET /api/subscriptions."""
        subs = await self.list_subscriptions(timeout=timeout)
        matched = None
        for sub in subs:
            if sub["id"] == self.subscription_id:
                matched = sub
                break
        if matched is None:
            return {
                "bridge_authenticated": True,
                "subscription_verified": False,
                "error_code": "subscription_not_found",
                "error_message": "Expected subscription_id was not returned by authenticated bridge",
                "subscription_count": len(subs),
            }
        if matched["channel"] != self.channel:
            return {
                "bridge_authenticated": True,
                "subscription_verified": False,
                "error_code": "subscription_channel_mismatch",
                "error_message": "Subscription channel does not match configured channel",
                "observed_channel": matched["channel"],
            }
        expires_at = matched.get("expires_at")
        if isinstance(expires_at, str) and expires_at:
            try:
                exp_dt = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
                if exp_dt <= datetime.now(timezone.utc):
                    return {
                        "bridge_authenticated": True,
                        "subscription_verified": False,
                        "error_code": "subscription_expired",
                        "error_message": "Matched subscription has expired",
                        "expires_at": expires_at,
                    }
            except ValueError:
                pass
        return {
            "bridge_authenticated": True,
            "subscription_verified": True,
            "subscription_id": matched["id"],
            "channel": matched["channel"],
            "expires_at": expires_at,
            "verified_at": datetime.now(timezone.utc).isoformat(),
        }

    async def health_check(self, timeout: int = 10) -> bool:
        try:
            res = await self.verify_binding(timeout=timeout)
            return bool(res.get("subscription_verified"))
        except Exception:
            return False

    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        channel: str = "default",
        timeout: int = 60,
        idempotency_key: Optional[str] = None,
        correlation_id: Optional[str] = None,
    ) -> dict[str, Any]:
        effective_channel = validate_channel(channel or self.channel)
        if effective_channel != self.channel:
            raise DefinitiveTransportError(
                "channel_binding_mismatch",
                "Requested channel does not match bound subscription channel",
            )
        metadata: dict[str, Any] = {}
        if correlation_id:
            metadata["correlation_id"] = correlation_id
        payload: dict[str, Any] = {
            "text": content,
            "channel": effective_channel,
            "subscription_id": self.subscription_id,
            "metadata": metadata,
        }
        if idempotency_key:
            payload["idempotency_key"] = idempotency_key

        try:
            async with self._client(timeout) as client:
                resp = await client.post("/api/messages", json=payload, headers=self._headers())
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("transport_timeout", "Dispatch timed out; remote delivery state is indeterminate")
        except httpx.HTTPError:
            raise IndeterminateTransportError("transport_error", "Network interruption during dispatch; delivery state is indeterminate")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("bridge_unauthorized", "Bridge rejected API credentials", revoked=True)
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", "Bridge returned an unexpected redirect")
        if 400 <= resp.status_code < 500:
            code = f"bridge_http_{resp.status_code}"
            try:
                err_body = resp.json()
                if isinstance(err_body, dict) and isinstance(err_body.get("code"), str):
                    code = err_body["code"]
            except Exception:
                pass
            raise DefinitiveTransportError(code, f"Bridge rejected message (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"bridge_http_{resp.status_code}", f"Bridge server error (HTTP {resp.status_code})")
        if resp.status_code not in (200, 201, 202):
            raise DefinitiveTransportError("unexpected_status", f"Unexpected HTTP status {resp.status_code}")

        try:
            data = resp.json()
        except Exception:
            raise IndeterminateTransportError(
                "invalid_bridge_json",
                "Bridge returned non-JSON acknowledgment after HTTP 2xx; delivery state is indeterminate",
            )

        if not isinstance(data, dict):
            raise IndeterminateTransportError(
                "invalid_response_schema",
                "Bridge acknowledgment is not a JSON object; delivery state is indeterminate",
            )
        request_id = data.get("request_id")
        if not isinstance(request_id, str) or not request_id.strip():
            raise IndeterminateTransportError(
                "missing_request_id",
                "Bridge acknowledgment missing valid request_id; delivery state is indeterminate",
            )
        resp_sub = data.get("subscription_id")
        if resp_sub is not None and resp_sub != self.subscription_id:
            raise IndeterminateTransportError(
                "mismatched_subscription_id",
                "Bridge acknowledgment subscription_id does not match binding; delivery state is indeterminate",
            )
        resp_chan = data.get("channel")
        if resp_chan is not None and resp_chan != effective_channel:
            raise IndeterminateTransportError(
                "mismatched_channel",
                "Bridge acknowledgment channel does not match binding; delivery state is indeterminate",
            )
        event_id = data.get("event_id")
        if event_id is not None and not isinstance(event_id, str):
            raise IndeterminateTransportError(
                "invalid_event_id",
                "Bridge acknowledgment event_id has invalid type; delivery state is indeterminate",
            )

        return {
            "bridge_request_id": request_id,
            "bridge_event_id": event_id,
            "native_message_id": None,  # dots-bridge does not expose a native OpenAI Dot message ID
            "subscription_id": resp_sub or self.subscription_id,
            "channel": resp_chan or effective_channel,
            "delivery_status": data.get("delivery_status"),
            "reply_status": data.get("reply_status"),
            "reply": data.get("reply"),
            "accepted": True,
            "provider_acknowledged": False,
            "queued": True,
        }

    async def get_message(self, account_id: str, request_id: str, timeout: int = 60) -> dict[str, Any]:
        try:
            async with self._client(timeout) as client:
                resp = await client.get(f"/api/messages/{request_id}", headers=self._headers())
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("transport_timeout", "Timed out fetching message status")
        except httpx.HTTPError:
            raise IndeterminateTransportError("transport_error", "Network error fetching message status")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("bridge_unauthorized", "Bridge rejected API credentials", revoked=True)
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", "Bridge returned an unexpected redirect")
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(f"bridge_http_{resp.status_code}", f"Bridge rejected get_message (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"bridge_http_{resp.status_code}", f"Bridge server error (HTTP {resp.status_code})")

        try:
            data = resp.json()
        except Exception:
            raise DefinitiveTransportError("invalid_bridge_json", "Bridge returned non-JSON message status")
        if not isinstance(data, dict):
            raise DefinitiveTransportError("invalid_response_schema", "Bridge message status must be a JSON object")
        if data.get("request_id") != request_id:
            raise DefinitiveTransportError("mismatched_request_id", "Bridge returned mismatched request_id")
        if data.get("subscription_id") is not None and data.get("subscription_id") != self.subscription_id:
            raise DefinitiveTransportError("mismatched_subscription_id", "Bridge returned mismatched subscription_id")
        if data.get("channel") is not None and data.get("channel") != self.channel:
            raise DefinitiveTransportError("mismatched_channel", "Bridge returned mismatched channel")
        return data

    async def list_responses(self, account_id: str, request_id: str, timeout: int = 60) -> dict[str, Any]:
        try:
            async with self._client(timeout) as client:
                resp = await client.get(f"/api/messages/{request_id}/responses", headers=self._headers())
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("transport_timeout", "Timed out fetching response messages")
        except httpx.HTTPError:
            raise IndeterminateTransportError("transport_error", "Network error fetching response messages")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("bridge_unauthorized", "Bridge rejected API credentials", revoked=True)
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", "Bridge returned an unexpected redirect")
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(f"bridge_http_{resp.status_code}", f"Bridge rejected list_responses (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"bridge_http_{resp.status_code}", f"Bridge server error (HTTP {resp.status_code})")

        try:
            data = resp.json()
        except Exception:
            raise DefinitiveTransportError("invalid_bridge_json", "Bridge returned non-JSON responses payload")
        if not isinstance(data, dict) or not isinstance(data.get("messages"), list):
            raise DefinitiveTransportError("invalid_response_schema", "Bridge responses payload missing messages list")
        for msg in data["messages"]:
            if not isinstance(msg, dict):
                raise DefinitiveTransportError("invalid_response_schema", "Invalid response message entry")
            if msg.get("request_id") is not None and msg.get("request_id") != request_id:
                raise DefinitiveTransportError("mismatched_request_id", "Response message has mismatched request_id")
        return data


def parse_chatgpt_access_token(access_token: str) -> dict[str, Any]:
    """Decode ChatGPT JWT access token claims (fail closed on missing account/user/exp)."""
    parts = (access_token or "").strip().split(".")
    if len(parts) != 3 or not parts[1]:
        raise SecurityValidationError("invalid_access_token", "Invalid ChatGPT access token format.")
    padded = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        claims = json.loads(raw.decode("utf-8"))
    except Exception:
        raise SecurityValidationError("invalid_access_token", "Could not decode ChatGPT access token payload.")
    if not isinstance(claims, dict):
        raise SecurityValidationError("invalid_access_token", "Invalid ChatGPT access token claims.")
    auth = claims.get("https://api.openai.com/auth") or {}
    profile = claims.get("https://api.openai.com/profile") or {}
    if not isinstance(auth, dict):
        auth = {}
    if not isinstance(profile, dict):
        profile = {}
    acct_id = str(auth.get("chatgpt_account_id") or "").strip()
    user_id = str(auth.get("chatgpt_user_id") or "").strip()
    acct_user_id = str(auth.get("chatgpt_account_user_id") or "").strip()
    email = str(profile.get("email") or "").strip()
    exp = claims.get("exp")
    iat = claims.get("iat")
    if not acct_id or not user_id or not isinstance(exp, (int, float)) or exp <= 0:
        raise SecurityValidationError(
            "invalid_access_token_claims",
            "ChatGPT access token is missing required account, user, or expiry claims.",
        )
    return {
        "chatgpt_account_id": acct_id,
        "chatgpt_user_id": user_id,
        "chatgpt_account_user_id": acct_user_id,
        "email": email,
        "iat": int(iat) if isinstance(iat, (int, float)) else 0,
        "exp": int(exp),
    }


def canonical_native_dots_binding_id(chatgpt_account_id: str, chatgpt_user_id: str, messaging_room_id: str) -> str:
    digest = hashlib.sha256(
        f"{chatgpt_account_id.strip()}\x00{chatgpt_user_id.strip()}\x00{messaging_room_id.strip()}".encode("utf-8")
    ).hexdigest()
    return f"dots-native:{digest}"


class NativeDotsTransport(DotsTransport):
    """Outbound-only native ChatGPT Dots HTTPS transport (no public ingress required).

    Stores renewable session credentials encrypted inside Stratosphere's CredentialStore
    via persist_credentials callback. Never bypasses MFA, Cloudflare challenges, or
    account authorization; fails closed on identity drift or expired sessions.
    """

    def __init__(
        self,
        access_token: str,
        session_token: str,
        *,
        messaging_room_id: str = "",
        dot_aeon_id: str = "",
        dot_member_id: str = "",
        dot_display_name: str = "",
        active_root_thread_id: str = "",
        api_base_url: str = "https://chatgpt.com",
        persist_credentials: Optional[Callable[[str, str], None]] = None,
        reload_credentials: Optional[Callable[[], Optional[tuple[str, str, int]]]] = None,
        persist_credentials_cas: Optional[Callable[[str, str, int], int]] = None,
        credential_generation: int = 0,
        refresh_lock_path: Optional[Path] = None,
        ambiguity_checker: Optional[Callable[[], bool]] = None,
        allow_post_401_retry: bool = False,
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        self.access_token = access_token.strip()
        self.session_token = session_token.strip()
        self.identity = parse_chatgpt_access_token(self.access_token)
        self.messaging_room_id = messaging_room_id.strip()
        self.dot_aeon_id = dot_aeon_id.strip()
        self.dot_member_id = dot_member_id.strip()
        self.dot_display_name = dot_display_name.strip()
        self.active_root_thread_id = active_root_thread_id.strip()
        self.api_base_url = (api_base_url or "https://chatgpt.com").strip().rstrip("/")
        self.channel = "native"
        self._persist_credentials = persist_credentials
        self._reload_credentials = reload_credentials
        self._persist_credentials_cas = persist_credentials_cas
        self._credential_generation = int(credential_generation)
        self._refresh_lock_path = refresh_lock_path
        self._ambiguity_checker = ambiguity_checker
        self._allow_post_401_retry = allow_post_401_retry
        self._http_transport = http_transport
        self._auth_lock = asyncio.Lock()
        self._room_verified = False

    def _client(self, timeout: float) -> httpx.AsyncClient:
        return make_httpx_client(self.api_base_url, timeout=timeout, transport=self._http_transport)

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self.access_token}",
            "ChatGPT-Account-Id": self.identity["chatgpt_account_id"],
            "X-OpenAI-Expected-Account-Id": self.identity["chatgpt_account_id"],
            "Content-Type": "application/json",
            "User-Agent": "StratosphereDotsNative/0.1",
        }

    def _raise_for_http_error(self, resp: httpx.Response, path: str) -> None:
        if resp.status_code == 403 and (resp.headers.get("cf-mitigated") or "").lower() == "challenge":
            raise IndeterminateTransportError(
                "cloudflare_challenge",
                "ChatGPT returned a Cloudflare verification challenge; Stratosphere will not bypass it.",
            )
        if resp.status_code == 401:
            raise DefinitiveTransportError(
                "session_expired",
                "ChatGPT native session expired or was revoked; re-authenticate this Dot account.",
                revoked=True,
            )
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", f"ChatGPT returned an unexpected redirect on {path}")
        if resp.status_code == 429:
            raise IndeterminateTransportError("rate_limited", "ChatGPT rate-limited the request; retry later.")
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(
                f"native_http_{resp.status_code}",
                f"ChatGPT rejected request on {path} (HTTP {resp.status_code})",
            )
        if resp.status_code >= 500:
            raise IndeterminateTransportError(
                f"native_http_{resp.status_code}",
                f"ChatGPT server error on {path} (HTTP {resp.status_code})",
            )

    def _acquire_cross_process_refresh_lock(self) -> Optional[int]:
        if self._refresh_lock_path is None:
            return None
        self._refresh_lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(str(self._refresh_lock_path), os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        return fd

    @staticmethod
    def _release_cross_process_refresh_lock(fd: Optional[int]) -> None:
        if fd is not None:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    async def _refresh_session(self, timeout: float = 20.0, *, force: bool = False) -> None:
        """Cross-process coordinated session refresh with CAS generation checks (STS-R15-012)."""
        lock_fd = self._acquire_cross_process_refresh_lock()
        try:
            if self._reload_credentials is not None:
                reloaded = self._reload_credentials()
                if reloaded is None:
                    raise DefinitiveTransportError(
                        "account_disconnected",
                        "Dot account was disconnected concurrently; refusing to refresh or resurrect credentials.",
                        revoked=True,
                    )
                latest_access, latest_session, latest_gen = reloaded
                if latest_gen != self._credential_generation or latest_access != self.access_token:
                    latest_id = parse_chatgpt_access_token(latest_access)
                    self.access_token = latest_access
                    self.session_token = latest_session
                    self.identity = latest_id
                    self._credential_generation = latest_gen
                    if not force and latest_id["exp"] - time.time() >= 300:
                        return

            if not self.session_token:
                raise DefinitiveTransportError(
                    "session_expired",
                    "No renewable ChatGPT session_token available; re-authenticate this Dot account.",
                    revoked=True,
                )
            headers = {
                "Authorization": f"Bearer {self.access_token}",
                "User-Agent": "StratosphereDotsNative/0.1",
                "Cookie": f"__Secure-next-auth.session-token={self.session_token}",
            }
            if self.identity.get("iat"):
                headers["X-OpenAI-Failed-Access-Token-Iat"] = str(self.identity["iat"])
            try:
                async with self._client(timeout) as client:
                    resp = await client.get(
                        "/api/auth/session?refresh=true&reason=token_expired",
                        headers=headers,
                    )
            except (httpx.TimeoutException, asyncio.TimeoutError):
                raise IndeterminateTransportError("session_refresh_timeout", "Timed out renewing ChatGPT session.")
            except httpx.HTTPError:
                raise IndeterminateTransportError("session_refresh_unreachable", "Failed to reach ChatGPT session renewal endpoint.")

            if resp.status_code != 200:
                self._raise_for_http_error(resp, "/api/auth/session")
            try:
                data = resp.json()
            except Exception:
                raise IndeterminateTransportError("invalid_refresh_json", "Invalid JSON returned during ChatGPT session renewal.")
            new_access = str((data or {}).get("accessToken") or "").strip()
            new_session = str((data or {}).get("sessionToken") or "").strip()
            if not new_access or not new_session:
                raise DefinitiveTransportError(
                    "session_expired",
                    "ChatGPT session renewal did not return valid tokens; re-authenticate this Dot account.",
                    revoked=True,
                )
            try:
                new_id = parse_chatgpt_access_token(new_access)
            except SecurityValidationError as exc:
                raise DefinitiveTransportError("session_identity_unreadable", exc.message, revoked=True)

            if (
                new_id["chatgpt_account_id"] != self.identity["chatgpt_account_id"]
                or new_id["chatgpt_user_id"] != self.identity["chatgpt_user_id"]
            ):
                raise DefinitiveTransportError(
                    "session_identity_drift",
                    "Renewed ChatGPT session belongs to a different account or user; refusing to continue.",
                    revoked=True,
                )
            if new_id["exp"] - time.time() < 60:
                raise DefinitiveTransportError(
                    "session_expired",
                    "Renewed ChatGPT access token is already expired; re-authenticate this Dot account.",
                    revoked=True,
                )
            if self._persist_credentials_cas is not None:
                try:
                    self._credential_generation = self._persist_credentials_cas(
                        new_access, new_session, self._credential_generation
                    )
                except CredentialGenerationConflictError as exc:
                    raise DefinitiveTransportError(
                        "credential_generation_conflict",
                        f"Refused stale or post-disconnect native credential write: {exc}",
                        revoked=True,
                    )
            elif self._persist_credentials is not None:
                self._persist_credentials(new_access, new_session)
            self.access_token = new_access
            self.session_token = new_session
            self.identity = new_id
        finally:
            self._release_cross_process_refresh_lock(lock_fd)

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        timeout: float = 30.0,
        allow_401_retry: Optional[bool] = None,
    ) -> dict[str, Any]:
        # STS-R15-013: Default to NO automatic 401 retry for mutating POST requests unless
        # provider message deduplication has been explicitly qualified.
        can_retry_401 = (method.upper() == "GET") if allow_401_retry is None else allow_401_retry
        async with self._auth_lock:
            if self.identity["exp"] - time.time() < 300:
                await self._refresh_session(timeout=min(timeout, 20.0))

            async def _once() -> httpx.Response:
                try:
                    async with self._client(timeout) as client:
                        return await client.request(method, path, headers=self._headers(), json=json_body)
                except (httpx.TimeoutException, asyncio.TimeoutError):
                    raise IndeterminateTransportError("native_timeout", f"Timed out calling ChatGPT {path}")
                except httpx.HTTPError:
                    raise IndeterminateTransportError("native_unreachable", f"Failed to reach ChatGPT {path}")

            resp = await _once()
            if resp.status_code == 401:
                if can_retry_401:
                    await self._refresh_session(timeout=min(timeout, 20.0), force=True)
                    resp = await _once()
                else:
                    try:
                        await self._refresh_session(timeout=min(timeout, 20.0), force=True)
                    except Exception:
                        pass
                    raise IndeterminateTransportError(
                        "native_post_auth_retry_blocked",
                        f"ChatGPT returned HTTP 401 on mutating {method.upper()} {path}; automatic replay is disabled until provider idempotency is verified.",
                    )

        if resp.status_code < 200 or resp.status_code >= 300:
            self._raise_for_http_error(resp, path)
        try:
            data = resp.json()
        except Exception:
            raise IndeterminateTransportError("invalid_native_json", f"ChatGPT returned invalid JSON on {path}")
        if not isinstance(data, dict):
            raise DefinitiveTransportError("invalid_native_schema", f"ChatGPT returned unexpected payload on {path}")
        return data

    async def discover_and_verify(self, timeout: float = 15.0) -> dict[str, Any]:
        """Discover the account's primary Dot and verify its DM room & Dot member identity."""
        primary = await self._request("GET", "/backend-api/tbo/primary", timeout=timeout)
        sel = primary.get("selection")
        if not isinstance(sel, dict) or not sel.get("available"):
            raise DefinitiveTransportError(
                "no_primary_dot",
                "No available primary Dot found on this ChatGPT account.",
            )
        thread_id = str(sel.get("thread_id") or "").strip()
        aeon_id = str(sel.get("aeon_id") or "").strip()
        room_id = str(sel.get("messaging_room_id") or "").strip()
        if not (thread_id and aeon_id and room_id):
            raise DefinitiveTransportError("incomplete_dot_identity", "Primary Dot response missing thread_id, aeon_id, or messaging_room_id.")

        profile = await self._request("GET", f"/backend-api/tbo/by-thread/{quote(thread_id, safe='')}", timeout=timeout)
        p_status = str(profile.get("status") or "").strip().lower()
        p_id = str(profile.get("id") or "").strip()
        p_room = str(profile.get("messaging_room_id") or "").strip()
        p_thread = str(profile.get("active_root_thread_id") or "").strip()
        if p_status != "active" or p_id != aeon_id or p_room != room_id or (p_thread and p_thread != thread_id):
            raise DefinitiveTransportError("dot_profile_mismatch", "Dot profile identity did not match primary Dot selection.")

        room = await self._request("GET", f"/backend-api/messaging/rooms/{quote(room_id, safe='')}", timeout=timeout)
        if (
            room.get("type") != "DM"
            or room.get("app_source") != "chatgpt:messaging"
            or room.get("id") != room_id
            or room.get("aeon_id") != aeon_id
        ):
            raise DefinitiveTransportError("dot_room_mismatch", "Verified messaging room does not match discovered Dot.")

        dot_member_id = ""
        for member in room.get("members") or []:
            if isinstance(member, dict) and member.get("aeon_id") == aeon_id and str(member.get("account_user_id") or "").strip():
                dot_member_id = str(member["account_user_id"]).strip()
                break
        if not dot_member_id:
            raise DefinitiveTransportError("dot_member_missing", "Dot room has no verified Dot member identity.")

        self.messaging_room_id = room_id
        self.dot_aeon_id = aeon_id
        self.dot_member_id = dot_member_id
        self.dot_display_name = str(profile.get("display_name") or "").strip() or "Your dot"
        self.active_root_thread_id = p_thread or thread_id
        self._room_verified = True
        return {
            "transport_mode": "native",
            "subscription_verified": True,
            "chatgpt_account_id": self.identity["chatgpt_account_id"],
            "chatgpt_user_id": self.identity["chatgpt_user_id"],
            "email": self.identity.get("email") or "",
            "dot_aeon_id": aeon_id,
            "dot_display_name": self.dot_display_name,
            "messaging_room_id": room_id,
            "active_root_thread_id": self.active_root_thread_id,
            "dot_member_id": dot_member_id,
        }

    async def verify_binding(self, timeout: int = 10) -> dict[str, Any]:
        """Verify native session & bound Dot room without mutating unrelated accounts."""
        if not (self.messaging_room_id and self.dot_aeon_id):
            return await self.discover_and_verify(timeout=float(timeout))
        room = await self._request(
            "GET",
            f"/backend-api/messaging/rooms/{quote(self.messaging_room_id, safe='')}",
            timeout=float(timeout),
        )
        if (
            room.get("type") != "DM"
            or room.get("app_source") != "chatgpt:messaging"
            or room.get("id") != self.messaging_room_id
            or room.get("aeon_id") != self.dot_aeon_id
        ):
            raise DefinitiveTransportError("dot_room_mismatch", "Bound Dot room identity mismatch.")
        dot_member_id = ""
        for member in room.get("members") or []:
            if isinstance(member, dict) and member.get("aeon_id") == self.dot_aeon_id and str(member.get("account_user_id") or "").strip():
                dot_member_id = str(member["account_user_id"]).strip()
                break
        if not dot_member_id:
            raise DefinitiveTransportError("dot_member_missing", "Bound Dot room has no verified Dot member.")
        self.dot_member_id = dot_member_id
        self._room_verified = True
        return {
            "transport_mode": "native",
            "subscription_verified": True,
            "chatgpt_account_id": self.identity["chatgpt_account_id"],
            "messaging_room_id": self.messaging_room_id,
            "dot_aeon_id": self.dot_aeon_id,
            "dot_member_id": dot_member_id,
        }

    async def health_check(self, timeout: int = 10) -> bool:
        try:
            res = await self.verify_binding(timeout=timeout)
            return bool(res.get("subscription_verified"))
        except Exception:
            return False

    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        channel: str = "native",
        timeout: int = 60,
        idempotency_key: Optional[str] = None,
        correlation_id: Optional[str] = None,
        reply_to_message_id: Optional[str] = None,
    ) -> dict[str, Any]:
        if not self._room_verified:
            await self.verify_binding(timeout=min(timeout, 15))
        req_id = (idempotency_key or "").strip() or f"strat-{int(time.time() * 1000)}"
        payload: dict[str, Any] = {
            "content": {"text": content},
            "request_id": req_id,
            "idempotency_token": req_id,
        }
        if reply_to_message_id:
            payload["reply_to"] = {"message_id": reply_to_message_id}
        data = await self._request(
            "POST",
            f"/backend-api/messaging/rooms/{quote(self.messaging_room_id, safe='')}/messages",
            json_body=payload,
            timeout=float(timeout),
            allow_401_retry=self._allow_post_401_retry,
        )
        msg_id = str(data.get("id") or "").strip()
        resp_req_id = str(data.get("request_id") or "").strip()
        if not msg_id or resp_req_id != req_id:
            raise IndeterminateTransportError(
                "native_send_identity_mismatch",
                "ChatGPT send response lacked matching message id or request_id; delivery outcome is unknown.",
            )
        return {
            "id": msg_id,
            "bridge_request_id": msg_id,
            "bridge_event_id": msg_id,
            "event_id": msg_id,
            "request_id": req_id,
            "room_id": self.messaging_room_id,
            "channel": self.channel,
            "delivery_status": "delivered",
            "reply_status": "pending",
            "created_at": data.get("created_at"),
        }

    async def list_history(
        self,
        *,
        limit: int = 32,
        after: Optional[str] = None,
        before: Optional[str] = None,
        timeout: int = 30,
    ) -> list[dict[str, Any]]:
        if not self._room_verified:
            await self.verify_binding(timeout=min(timeout, 15))
        qs = f"limit={max(1, min(int(limit), 100))}"
        if after:
            qs += f"&after={quote(after, safe='')}"
        if before:
            qs += f"&before={quote(before, safe='')}"
        data = await self._request(
            "GET",
            f"/backend-api/messaging/rooms/{quote(self.messaging_room_id, safe='')}/messages?{qs}",
            timeout=float(timeout),
        )
        items = data.get("items")
        if not isinstance(items, list):
            raise DefinitiveTransportError("invalid_native_history_schema", "ChatGPT room messages payload missing items list.")
        return [m for m in items if isinstance(m, dict) and not m.get("deleted_at")]

    async def get_message(self, account_id: str, request_id: str, timeout: int = 60, *, max_pages: int = 5) -> dict[str, Any]:
        """Correlate a Dot reply using verified native reply references or strict unambiguous admission (STS-R15-011).

        - Uses bounded pagination (`before` cursor up to `max_pages`) to locate older pending requests.
        - Prefers explicit `reply_to.message_id == sent_id` authored by verified `dot_member_id`.
        - Never blindly attributes a subsequent timestamp-only message as definitively correlated
          when interleaved user messages, multiple Dot messages, or concurrent ambiguity hazards exist;
          classifies uncertain replies as `unconfirmed`.
        """
        all_items: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        sent_msg = None
        cursor_before: Optional[str] = None

        for _page in range(max(1, max_pages)):
            page_items = await self.list_history(limit=32, before=cursor_before, timeout=timeout)
            if not page_items:
                break
            new_count = 0
            for m in page_items:
                mid = str(m.get("id") or "")
                if mid and mid in seen_ids:
                    continue
                if mid:
                    seen_ids.add(mid)
                all_items.append(m)
                new_count += 1
                if m.get("id") == request_id or m.get("request_id") == request_id:
                    sent_msg = m
            if sent_msg is not None or new_count == 0 or len(page_items) < 32:
                break
            oldest = page_items[-1].get("id")
            if not oldest or oldest == cursor_before:
                break
            cursor_before = str(oldest)

        if sent_msg is None:
            return {
                "id": request_id,
                "delivery_status": "delivered",
                "reply_status": "pending",
                "reply": None,
            }
        sent_id = str(sent_msg.get("id") or request_id)
        sent_created = str(sent_msg.get("created_at") or "")

        direct_replies: list[dict[str, Any]] = []
        subsequent_dot_msgs: list[dict[str, Any]] = []
        interleaved_other_msgs: list[dict[str, Any]] = []

        for m in all_items:
            if m.get("id") == sent_id:
                continue
            m_created = str(m.get("created_at") or "")
            is_subsequent = bool(sent_created and m_created and m_created > sent_created)
            is_dot_author = bool(self.dot_member_id and m.get("account_user_id") == self.dot_member_id)
            reply_to = m.get("reply_to") if isinstance(m.get("reply_to"), dict) else {}
            is_direct_reply = reply_to.get("message_id") == sent_id

            if is_dot_author:
                text = str((m.get("content") or {}).get("text") or "").strip() if isinstance(m.get("content"), dict) else ""
                if not text:
                    continue
                rec = {
                    "id": m.get("id"),
                    "text": text,
                    "created_at": m_created,
                    "sender": m.get("account_user_id"),
                }
                if is_direct_reply:
                    direct_replies.append(rec)
                elif is_subsequent:
                    subsequent_dot_msgs.append(rec)
            elif is_subsequent:
                interleaved_other_msgs.append(m)

        if direct_replies:
            direct_replies.sort(key=lambda r: r["created_at"] or "")
            best = direct_replies[0]
            return {
                "id": sent_id,
                "delivery_status": "delivered",
                "reply_status": "replied",
                "correlation_mode": "direct_reply_ref",
                "reply": best["text"],
                "reply_message_id": best["id"],
            }

        if subsequent_dot_msgs:
            has_hazard = bool(self._ambiguity_checker and self._ambiguity_checker())
            return {
                "id": sent_id,
                "delivery_status": "delivered",
                "reply_status": "unconfirmed",
                "ambiguous": True,
                "correlation_mode": "unconfirmed_subsequent_without_reply_ref",
                "ambiguity_reasons": [
                    reason
                    for cond, reason in (
                        (True, "missing_native_reply_reference"),
                        (len(subsequent_dot_msgs) > 1, "multiple_subsequent_dot_messages"),
                        (bool(interleaved_other_msgs), "interleaved_user_or_browser_messages"),
                        (has_hazard, "concurrent_or_unresolved_room_operations"),
                    )
                    if cond
                ],
                "candidate_reply_count": len(subsequent_dot_msgs),
                "reply": None,
            }

        return {
            "id": sent_id,
            "delivery_status": "delivered",
            "reply_status": "pending",
            "reply": None,
        }

    async def list_responses(self, account_id: str, request_id: str, timeout: int = 60) -> dict[str, Any]:
        msg = await self.get_message(account_id, request_id, timeout=timeout)
        messages: list[dict[str, Any]] = []
        if msg.get("reply"):
            messages.append(
                {
                    "id": msg.get("reply_message_id") or request_id,
                    "request_id": request_id,
                    "content": msg["reply"],
                }
            )
        return {"messages": messages}


def _transport_for_account(
    registry,
    credentials,
    account_id: str,
    *,
    http_transport_factory: Optional[Callable[[str], Optional[httpx.AsyncBaseTransport]]] = None,
) -> DotsTransport:
    acc = registry.get_account(account_id)
    if not acc or not acc.credential_ref:
        return NullDotsTransport()
    cred, cred_gen = credentials.get_with_generation(acc.credential_ref)
    if not isinstance(cred, dict):
        return NullDotsTransport()
    if cred.get("transport_mode") == "native":
        access_token = cred.get("access_token")
        session_token = cred.get("session_token")
        if not (access_token and session_token):
            return NullDotsTransport()
        api_base = str(cred.get("api_base_url") or "https://chatgpt.com").strip().rstrip("/")
        http_transport = http_transport_factory(api_base) if http_transport_factory else None
        cred_ref = acc.credential_ref
        room_id_val = str(cred.get("messaging_room_id") or "")
        safe_acct = re.sub(r"[^A-Za-z0-9_.-]+", "_", account_id)
        refresh_lock_path = Path(credentials.store_dir).parent / "locks" / f"native-refresh-{safe_acct}.lock"

        def _reload() -> Optional[tuple[str, str, int]]:
            if registry.get_account(account_id) is None:
                return None
            latest, gen = credentials.get_with_generation(cred_ref)
            if not isinstance(latest, dict):
                return None
            at = str(latest.get("access_token") or "").strip()
            st = str(latest.get("session_token") or "").strip()
            if not (at and st):
                return None
            return at, st, gen

        def _persist_cas(new_access: str, new_session: str, expected_gen: int) -> int:
            if registry.get_account(account_id) is None:
                raise CredentialGenerationConflictError(f"Account '{account_id}' was disconnected concurrently.")
            latest, _cur_gen = credentials.get_with_generation(cred_ref)
            if not isinstance(latest, dict):
                raise CredentialGenerationConflictError(f"Credential '{cred_ref}' no longer exists.")
            updated = dict(latest)
            updated["access_token"] = new_access
            updated["session_token"] = new_session
            return credentials.put_if_generation(cred_ref, updated, expected_gen, require_existing=True)

        def _ambiguity_check() -> bool:
            try:
                return registry.has_ambiguity_hazard(Provider.OPENAI_DOTS.value, account_id, room_id_val or None)
            except Exception:
                return False

        try:
            return NativeDotsTransport(
                access_token,
                session_token,
                messaging_room_id=room_id_val,
                dot_aeon_id=str(cred.get("dot_aeon_id") or ""),
                dot_member_id=str(cred.get("dot_member_id") or ""),
                dot_display_name=str(cred.get("dot_display_name") or ""),
                active_root_thread_id=str(cred.get("active_root_thread_id") or ""),
                api_base_url=api_base,
                reload_credentials=_reload,
                persist_credentials_cas=_persist_cas,
                credential_generation=cred_gen,
                refresh_lock_path=refresh_lock_path,
                ambiguity_checker=_ambiguity_check,
                allow_post_401_retry=False,
                http_transport=http_transport,
            )
        except SecurityValidationError:
            return NullDotsTransport()

    url = cred.get("bridge_url") or cred.get("bridge_base_url")
    key = cred.get("bridge_api_key") or cred.get("bridge_key")
    consumer_id = cred.get("consumer_id")
    subscription_id = cred.get("subscription_id")
    channel = cred.get("channel") or "default"
    if not (url and key and consumer_id and subscription_id):
        return NullDotsTransport()
    try:
        canonical_url = canonicalize_bridge_url(url)
        sub_id = validate_subscription_id(subscription_id)
        chan = validate_channel(channel)
    except SecurityValidationError:
        return NullDotsTransport()
    http_transport = http_transport_factory(canonical_url) if http_transport_factory else None
    return HttpDotsTransport(
        canonical_url,
        key,
        consumer_id,
        sub_id,
        chan,
        http_transport=http_transport,
    )


def _transport() -> DotsTransport:
    return NullDotsTransport()


def _caps(agent_id: str, transport_configured: bool, verified: bool, *, native_mode: bool = False) -> CapabilityManifest:
    send_support = SupportLevel.EMULATED if (transport_configured and verified) else SupportLevel.UNKNOWN
    send_qual = (
        QualificationStatus.IMPLEMENTED_NOT_LIVE
        if (transport_configured and verified)
        else QualificationStatus.UNVERIFIED
    )
    return CapabilityManifest(
        provider=Provider.OPENAI_DOTS,
        agent_id=agent_id,
        capabilities=[
            Capability(
                name="account_authenticate",
                support=SupportLevel.NATIVE,
                qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE,
                notes="Authenticated Dots Bridge API key + MCP Events subscription binding.",
            ),
            Capability(
                name="agent_discovery",
                support=SupportLevel.EMULATED,
                qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE,
                notes="Bound to verified Dots Bridge subscription.",
            ),
            Capability(
                name="multi_account",
                support=SupportLevel.NATIVE,
                qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE,
                notes="Independent per-account bridge origin and unique subscription binding enforced.",
            ),
            Capability(
                name="send_message",
                support=send_support,
                qualification=send_qual,
                notes="Via authenticated Dots Bridge /api/messages.",
            ),
            Capability(
                name="response_retrieval",
                support=send_support,
                qualification=send_qual,
                notes="Correlated retrieval via /api/messages/{id} and /responses.",
            ),
            Capability(
                name="conversation_history",
                support=SupportLevel.NATIVE if (native_mode and transport_configured and verified) else SupportLevel.UNSUPPORTED,
                qualification=send_qual if native_mode else QualificationStatus.UNVERIFIED,
                notes="Via native ChatGPT Dots room messages endpoint." if native_mode else None,
            ),
            Capability(name="event_streaming", support=SupportLevel.UNKNOWN, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="execution_control", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="attachments", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="confirmation_handling", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
        ],
    )


def _request_fingerprint(agent_id: str, channel: str, content: str, correlation_id: Optional[str]) -> str:
    canonical = json.dumps(
        {"agent_id": agent_id, "channel": channel, "content": content, "correlation_id": correlation_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _map_bridge_status(data: dict[str, Any]) -> str:
    reply_status = data.get("reply_status")
    delivery_status = data.get("delivery_status")
    if reply_status == "replied" or data.get("reply") is not None:
        return OperationStatus.RESPONSE_RECEIVED.value
    if reply_status in ("failed", "expired", "cancelled") or delivery_status in ("failed", "dead_letter", "expired"):
        return OperationStatus.DEFINITIVELY_FAILED.value
    if delivery_status in ("delivered", "acknowledged"):
        return OperationStatus.DELIVERY_OBSERVED.value
    return OperationStatus.QUEUED_BY_BRIDGE.value


class DotsAdapter(AgentAdapter):
    provider = "openai-dots"

    def __init__(
        self,
        registry,
        credentials,
        *,
        http_transport_factory: Optional[Callable[[str], Optional[httpx.AsyncBaseTransport]]] = None,
    ):
        self.registry = registry
        self.credentials = credentials
        self._http_transport_factory = http_transport_factory

    def _get_transport(self, account_id: str) -> DotsTransport:
        return _transport_for_account(
            self.registry,
            self.credentials,
            account_id,
            http_transport_factory=self._http_transport_factory,
        )

    async def discover_accounts(self):
        return self.registry.list_accounts(Provider.OPENAI_DOTS)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        creds_in.pop("bridge_cmd", None)

        if str(creds_in.get("transport_mode") or "").strip().lower() == "native":
            return await self._authenticate_native(request, creds_in)

        bridge_url_raw = creds_in.get("bridge_url") or creds_in.get("bridge_base_url")
        bridge_key = creds_in.get("bridge_api_key") or creds_in.get("bridge_key")
        consumer_id = creds_in.get("consumer_id")
        subscription_id_raw = creds_in.get("subscription_id")
        channel_raw = creds_in.get("channel") or "default"

        has_all_bridge = all(
            isinstance(v, str) and bool(v.strip())
            for v in (bridge_url_raw, bridge_key, consumer_id, subscription_id_raw)
        )
        if not has_all_bridge:
            has_legacy = any(creds_in.get(k) for k in ("session_token", "cookie", "access_token"))
            err_code = "legacy_credentials_unsupported" if has_legacy else "missing_credentials"
            err_msg = (
                "Legacy session_token/cookie/access_token enrollment is unsupported for bridge transport. "
                "Provide bridge_url, bridge_api_key, consumer_id, and subscription_id, or explicitly select transport_mode='native'."
                if has_legacy
                else "Provide bridge_url, bridge_api_key, consumer_id, and subscription_id."
            )
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code=err_code,
                error=err_msg,
                requires_interaction=True,
                interaction_hint="Run scripts/setup-transports.sh to prepare Dots Bridge instances and supply bridge_url, bridge_api_key, consumer_id, and subscription_id.",
            )

        try:
            canonical_url = canonicalize_bridge_url(bridge_url_raw)
            subscription_id = validate_subscription_id(subscription_id_raw)
            channel = validate_channel(channel_raw)
        except SecurityValidationError as exc:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        binding_id = canonical_dots_binding_id(canonical_url, subscription_id)
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code="duplicate_binding",
                error="This Dots Bridge subscription is already bound to another account.",
                requires_interaction=False,
            )

        account_id = self.registry.new_id("dots-")
        cred_ref = f"dots:{account_id}"
        bridge_instance_id = creds_in.get("bridge_instance_id") or canonical_url

        stored_cred: dict[str, Any] = {
            "transport_mode": "bridge",
            "alias": request.alias,
            "channel": channel,
            "bridge_url": canonical_url,
            "bridge_api_key": bridge_key.strip(),
            "consumer_id": consumer_id.strip(),
            "subscription_id": subscription_id,
            "bridge_instance_id": bridge_instance_id,
            "verification_status": VerificationState.CONFIGURED.value,
        }

        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.OPENAI_DOTS,
            alias=request.alias,
            external_account_id=creds_in.get("external_account_id"),
            workspace_id=creds_in.get("workspace_id"),
            display_name=request.alias,
            credential_ref=cred_ref,
            verification_status=VerificationState.CONFIGURED.value,
            binding_id=binding_id,
            bridge_instance_id=bridge_instance_id,
        )

        # Persist account & credentials BEFORE resolving transport so verification actually runs
        self.credentials.put(cred_ref, stored_cred)
        try:
            self.registry.upsert_account(identity)
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code="duplicate_binding",
                error=str(exc),
                requires_interaction=False,
            )

        agent_id = self.registry.new_id("dot-")
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=account_id,
                native_agent_id=creds_in.get("native_agent_id"),
                display_name=request.alias,
            )
        )

        vres = await self.verify_account(account_id, run_challenge=False)
        verified = vres.verified
        verify_error_code = vres.error_code
        verify_hint = None if verified else vres.error_message
        updated_acc = self.registry.get_account(account_id)
        if updated_acc is not None:
            identity = updated_acc

        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.OPENAI_DOTS,
            identity=identity,
            verified=verified,
            error_code=verify_error_code,
            requires_interaction=not verified,
            interaction_hint=verify_hint,
        )

    async def _authenticate_native(self, request: AuthRequest, creds_in: dict[str, Any]) -> AuthResult:
        """Enroll an OpenAI Dot account using the selectable outbound-only native transport."""
        access_token = str(creds_in.get("access_token") or "").strip()
        session_token = str(creds_in.get("session_token") or "").strip()
        api_base_url = str(creds_in.get("api_base_url") or "https://chatgpt.com").strip().rstrip("/")
        if not (access_token and session_token):
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code="missing_native_session_credentials",
                error="Both access_token and renewable session_token are required for native Dots connection.",
                requires_interaction=True,
                interaction_hint="Sign in at https://chatgpt.com and provide accessToken and sessionToken from /api/auth/session.",
            )
        try:
            id_claims = parse_chatgpt_access_token(access_token)
        except SecurityValidationError as exc:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        http_t = self._http_transport_factory(api_base_url) if self._http_transport_factory else None
        probe_transport = NativeDotsTransport(
            access_token,
            session_token,
            api_base_url=api_base_url,
            http_transport=http_t,
        )
        try:
            discovered = await probe_transport.discover_and_verify(timeout=15.0)
        except DefinitiveTransportError as exc:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )
        except IndeterminateTransportError as exc:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        binding_id = canonical_native_dots_binding_id(
            id_claims["chatgpt_account_id"],
            id_claims["chatgpt_user_id"],
            discovered["messaging_room_id"],
        )
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code="duplicate_binding",
                error="This ChatGPT Dot account/room is already bound to another Stratosphere account.",
                requires_interaction=False,
            )

        account_id = self.registry.new_id("dots-")
        cred_ref = f"dots:{account_id}"
        stored_cred: dict[str, Any] = {
            "transport_mode": "native",
            "alias": request.alias,
            "channel": "native",
            "api_base_url": api_base_url,
            "access_token": probe_transport.access_token,
            "session_token": probe_transport.session_token,
            "chatgpt_account_id": id_claims["chatgpt_account_id"],
            "chatgpt_user_id": id_claims["chatgpt_user_id"],
            "chatgpt_account_user_id": id_claims.get("chatgpt_account_user_id") or "",
            "email": id_claims.get("email") or "",
            "dot_aeon_id": discovered["dot_aeon_id"],
            "dot_display_name": discovered["dot_display_name"],
            "messaging_room_id": discovered["messaging_room_id"],
            "active_root_thread_id": discovered["active_root_thread_id"],
            "dot_member_id": discovered["dot_member_id"],
            "verification_status": VerificationState.SUBSCRIPTION_VERIFIED.value,
        }
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.OPENAI_DOTS,
            alias=request.alias,
            external_account_id=id_claims["chatgpt_account_id"],
            workspace_id=id_claims["chatgpt_account_id"],
            display_name=request.alias or discovered["dot_display_name"],
            credential_ref=cred_ref,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            verified_at=datetime.now(timezone.utc),
            binding_id=binding_id,
            bridge_instance_id=f"native:{request.alias or account_id}",
        )
        self.credentials.put(cred_ref, stored_cred)
        try:
            self.registry.upsert_account(identity)
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.OPENAI_DOTS,
                error_code="duplicate_binding",
                error=str(exc),
                requires_interaction=False,
            )

        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            verified_at=datetime.now(timezone.utc),
            evidence=discovered,
        )
        agent_id = self.registry.new_id("dot-")
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=account_id,
                native_agent_id=discovered["dot_aeon_id"],
                display_name=discovered["dot_display_name"] or request.alias,
            )
        )
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.OPENAI_DOTS,
            identity=self.registry.get_account(account_id) or identity,
            verified=True,
            requires_interaction=False,
        )

    async def verify_account(
        self,
        account_id: str,
        *,
        run_challenge: bool = False,
        challenge_timeout_s: int = 30,
    ) -> VerifyResult:
        acc = self.registry.get_account(account_id)
        if not acc:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message="Account not found",
            )
        t = self._get_transport(account_id)
        if not isinstance(t, (HttpDotsTransport, NativeDotsTransport)):
            self.registry.update_account_verification(account_id, VerificationState.REGISTERED.value)
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=False,
                verification_status=VerificationState.REGISTERED.value,
                binding_id=acc.binding_id,
                error_code="incomplete_binding",
                error_message="Account lacks complete trusted bridge binding",
            )

        try:
            probe = await t.verify_binding(timeout=10)
        except DefinitiveTransportError as exc:
            new_state = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            self.registry.update_account_verification(account_id, new_state, evidence={"error_code": exc.code})
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=False,
                verification_status=new_state,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )
        except IndeterminateTransportError as exc:
            self.registry.update_account_verification(account_id, VerificationState.DEGRADED.value, evidence={"error_code": exc.code})
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )

        if not probe.get("subscription_verified"):
            new_state = VerificationState.BRIDGE_AUTHENTICATED.value
            self.registry.update_account_verification(account_id, new_state, evidence=probe)
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=False,
                verification_status=new_state,
                binding_id=acc.binding_id,
                error_code=probe.get("error_code"),
                error_message=probe.get("error_message"),
                details=probe,
            )

        now = datetime.now(timezone.utc)
        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            verified_at=now,
            evidence=probe,
        )

        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=True,
                verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
                external_account_id=acc.external_account_id,
                binding_id=acc.binding_id,
                details=probe,
            )

        # Narrowly scoped harmless correlated qualification challenge
        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("qual-")
        receipt = await self.send(
            SendRequest(
                agent_id=agent_id,
                content=f"Stratosphere qualification ping [{token}]: reply with {token}",
                correlation_id=token,
                wait=True,
                timeout_s=challenge_timeout_s,
                qualification_mode=True,
            )
        )
        got_reply = receipt.status == OperationStatus.RESPONSE_RECEIVED.value and isinstance(receipt.reply, str) and bool(receipt.reply.strip())
        token_matched = got_reply and (token in receipt.reply)
        if token_matched:
            evidence = {
                **probe,
                "challenge_token": token,
                "challenge_request_id": receipt.local_request_id,
                "bridge_request_id": receipt.bridge_request_id,
                "challenge_verified": True,
                "challenge_verified_at": datetime.now(timezone.utc).isoformat(),
            }
            self.registry.update_account_verification(
                account_id,
                VerificationState.AGENT_RESPONSE_VERIFIED.value,
                verified_at=datetime.now(timezone.utc),
                evidence=evidence,
            )
            return VerifyResult(
                account_id=account_id,
                provider=Provider.OPENAI_DOTS,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                external_account_id=acc.external_account_id,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=evidence,
            )

        err_code = "challenge_token_mismatch" if got_reply else (receipt.error_code or "challenge_no_reply")
        err_msg = (
            "Agent replied, but response did not contain the expected qualification token"
            if got_reply
            else (receipt.error_message or "Subscription verified, but agent did not reply within timeout")
        )
        fail_evidence = {
            **probe,
            "challenge_token": token,
            "challenge_request_id": receipt.local_request_id,
            "challenge_verified": False,
            "challenge_error_code": err_code,
        }
        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            evidence=fail_evidence,
        )
        return VerifyResult(
            account_id=account_id,
            provider=Provider.OPENAI_DOTS,
            verified=False,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            external_account_id=acc.external_account_id,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply if got_reply else None,
            error_code=err_code,
            error_message=err_msg,
            details=fail_evidence,
        )

    async def discover_agents(self, account_id: str):
        ags = self.registry.list_agents(account_id)
        if not ags:
            aid = self.registry.new_id("dot-")
            ag = AgentIdentity(agent_id=aid, provider=Provider.OPENAI_DOTS, account_id=account_id, display_name="Dot")
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return _caps(agent_id, False, False)
        acc = self.registry.get_account(ag.account_id)
        t = self._get_transport(ag.account_id)
        tc = isinstance(t, (HttpDotsTransport, NativeDotsTransport))
        verified = bool(acc and acc.verification_status in VERIFIED_DISPATCH_STATES)
        return _caps(agent_id, tc, verified, native_mode=isinstance(t, NativeDotsTransport))

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=Provider.OPENAI_DOTS, account_id="", connected=False, status="not_found")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            return AgentHealth(agent_id=agent_id, provider=Provider.OPENAI_DOTS, account_id=ag.account_id, connected=False, status="not_enrolled")

        t = self._get_transport(ag.account_id)
        evidence = self.registry.get_verification_evidence(ag.account_id) or {}
        if not isinstance(t, (HttpDotsTransport, NativeDotsTransport)):
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                connected=False,
                status=acc.verification_status,
                last_seen=acc.verified_at,
                details={"binding_configured": False, "binding_id": acc.binding_id},
            )

        try:
            probe = await t.verify_binding(timeout=5)
        except DefinitiveTransportError as exc:
            status = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                connected=False,
                status=status,
                last_seen=acc.verified_at,
                details={"binding_configured": True, "error_code": exc.code, "binding_id": acc.binding_id},
            )
        except IndeterminateTransportError as exc:
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                connected=False,
                status=VerificationState.DEGRADED.value,
                last_seen=acc.verified_at,
                details={"binding_configured": True, "error_code": exc.code, "binding_id": acc.binding_id},
            )

        if probe.get("subscription_verified"):
            effective_status = (
                acc.verification_status
                if acc.verification_status in VERIFIED_DISPATCH_STATES
                else VerificationState.SUBSCRIPTION_VERIFIED.value
            )
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                connected=acc.verification_status in VERIFIED_DISPATCH_STATES,
                status=effective_status,
                last_seen=acc.verified_at,
                details={"binding_configured": True, "binding_id": acc.binding_id, "channel": t.channel, "evidence_present": bool(evidence)},
            )

        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.OPENAI_DOTS,
            account_id=ag.account_id,
            connected=False,
            status=VerificationState.BRIDGE_AUTHENTICATED.value,
            last_seen=acc.verified_at,
            details={"binding_configured": True, "binding_id": acc.binding_id, "error_code": probe.get("error_code")},
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            raise ValueError(f"unknown account {ag.account_id}")

        t = self._get_transport(ag.account_id)
        bound_channel = t.channel if isinstance(t, (HttpDotsTransport, NativeDotsTransport)) else "default"
        requested_channel = request.channel or bound_channel
        idempotency_key = request.idempotency_key
        fingerprint = _request_fingerprint(request.agent_id, requested_channel, request.content, request.correlation_id)

        # Idempotent replay / reconciliation check BEFORE creating a new local_request_id
        existing_op = None
        if idempotency_key:
            existing_op = self.registry.get_operation_by_idempotency(ag.account_id, idempotency_key)
            if existing_op is not None:
                if existing_op.get("request_fingerprint") and existing_op["request_fingerprint"] != fingerprint:
                    code, msg = sanitize_error("idempotency_conflict", "idempotency_key already used for a different request")
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.OPENAI_DOTS,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        channel=requested_channel,
                        conversation_id=request.conversation_id,
                        correlation_id=request.correlation_id,
                        idempotency_key=idempotency_key,
                        accepted=False,
                        status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        error_code=code,
                        error_message=msg,
                    )
                if existing_op["status"] in (
                    OperationStatus.QUEUED_BY_BRIDGE.value,
                    OperationStatus.DELIVERY_OBSERVED.value,
                    OperationStatus.RESPONSE_RECEIVED.value,
                ):
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.OPENAI_DOTS,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        channel=existing_op.get("channel"),
                        conversation_id=existing_op.get("conversation_id"),
                        bridge_request_id=existing_op.get("bridge_request_id"),
                        bridge_event_id=existing_op.get("bridge_event_id"),
                        native_message_id=existing_op.get("native_message_id"),
                        correlation_id=existing_op.get("correlation_id"),
                        idempotency_key=idempotency_key,
                        accepted=True,
                        provider_acknowledged=False,
                        queued=existing_op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value,
                        status=existing_op["status"],
                        reply=existing_op.get("reply_text"),
                    )

        local_id = existing_op["local_request_id"] if existing_op else self.registry.new_id("req-")
        effective_idem_key = idempotency_key or f"{ag.account_id}:{local_id}"

        if existing_op is None:
            self.registry.record_operation(
                local_id,
                Provider.OPENAI_DOTS.value,
                ag.account_id,
                request.agent_id,
                None,
                request.conversation_id,
                OperationStatus.PENDING_DISPATCH.value,
                channel=requested_channel,
                idempotency_key=effective_idem_key,
                request_fingerprint=fingerprint,
                correlation_id=request.correlation_id,
            )

        # Reject unsupported request options explicitly
        if request.attachments:
            code, msg = sanitize_error("attachments_unsupported", "Attachments are not supported by Dots Bridge")
            self.registry.update_operation_status(local_id, OperationStatus.UNSUPPORTED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )

        # Enforce verified binding for ordinary dispatch
        allowed_states = set(VERIFIED_DISPATCH_STATES)
        if request.qualification_mode:
            allowed_states.add(VerificationState.BRIDGE_AUTHENTICATED.value)
        if acc.verification_status not in allowed_states:
            code, msg = sanitize_error(
                "account_unverified",
                f"Account is in '{acc.verification_status}' state; verify binding before dispatching.",
            )
            self.registry.update_operation_status(
                local_id, OperationStatus.REJECTED_BEFORE_DISPATCH.value, error_code=code, error_message=msg
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        try:
            res = await t.send(
                ag.account_id,
                request.agent_id,
                request.content,
                channel=requested_channel,
                timeout=request.timeout_s,
                idempotency_key=effective_idem_key,
                correlation_id=request.correlation_id,
            )
        except UnsupportedOperation as exc:
            code, msg = sanitize_error("transport_unsupported", str(exc))
            self.registry.update_operation_status(local_id, OperationStatus.UNSUPPORTED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )
        except DefinitiveTransportError as exc:
            code, msg = sanitize_error(exc.code, exc.message)
            op_status = OperationStatus.REVOKED.value if exc.revoked else OperationStatus.DEFINITIVELY_FAILED.value
            if exc.revoked:
                self.registry.update_account_verification(ag.account_id, VerificationState.REVOKED.value)
            self.registry.update_operation_status(local_id, op_status, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=op_status,
                error_code=code,
                error_message=msg,
            )
        except IndeterminateTransportError as exc:
            code, msg = sanitize_error(exc.code, exc.message)
            self.registry.update_operation_status(
                local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )
        except (TimeoutError, asyncio.TimeoutError):
            code, msg = sanitize_error("transport_timeout", "Dispatch timed out; remote delivery state is indeterminate")
            self.registry.update_operation_status(
                local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )
        except Exception:
            code, msg = sanitize_error("dispatch_error", "Unexpected error during dispatch")
            self.registry.update_operation_status(
                local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=requested_channel,
                conversation_id=request.conversation_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        bridge_rid = res["bridge_request_id"]
        bridge_eid = res.get("bridge_event_id")
        native_id = res.get("native_message_id")
        channel = res.get("channel") or requested_channel
        updated = self.registry.update_operation_status(
            local_id,
            OperationStatus.QUEUED_BY_BRIDGE.value,
            native_id,
            bridge_request_id=bridge_rid,
            bridge_event_id=bridge_eid,
            channel=channel,
            delivery_status=res.get("delivery_status"),
            reply_status=res.get("reply_status"),
            reply_text=res.get("reply"),
        )
        if not updated:
            code, msg = sanitize_error("account_deleted", "Account or operation was deleted during in-flight dispatch")
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=channel,
                conversation_id=request.conversation_id,
                bridge_request_id=bridge_rid,
                bridge_event_id=bridge_eid,
                native_message_id=native_id,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem_key,
                accepted=False,
                status=OperationStatus.REVOKED.value,
                error_code=code,
                error_message=msg,
            )

        receipt = SendReceipt(
            local_request_id=local_id,
            provider=Provider.OPENAI_DOTS,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            channel=channel,
            conversation_id=request.conversation_id,
            bridge_request_id=bridge_rid,
            bridge_event_id=bridge_eid,
            native_message_id=native_id,
            correlation_id=request.correlation_id,
            idempotency_key=effective_idem_key,
            accepted=True,
            provider_acknowledged=False,
            observed_activation=False,
            queued=True,
            status=OperationStatus.QUEUED_BY_BRIDGE.value,
        )

        if request.wait:
            waited = await self.wait_result(request.agent_id, local_id, timeout_s=request.timeout_s)
            receipt.status = waited.status
            receipt.reply = waited.reply
            receipt.queued = waited.status == OperationStatus.QUEUED_BY_BRIDGE.value
            receipt.observed_activation = waited.status in (
                OperationStatus.DELIVERY_OBSERVED.value,
                OperationStatus.RESPONSE_RECEIVED.value,
            )
            if waited.error_code:
                receipt.error_code = waited.error_code
                receipt.error_message = waited.error_message
        return receipt

    async def get_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        request_timeout_s: float = 30.0,
    ) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        if not op or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")

        bridge_rid = op.get("bridge_request_id")
        if not bridge_rid:
            return OperationResult(
                local_request_id=local_request_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=agent_id,
                status=op["status"],
                channel=op.get("channel"),
                conversation_id=op.get("conversation_id"),
                correlation_id=op.get("correlation_id"),
                error_code=op.get("error_code"),
                error_message=op.get("error_message"),
            )

        t = self._get_transport(ag.account_id)
        if not isinstance(t, (HttpDotsTransport, NativeDotsTransport)):
            return OperationResult(
                local_request_id=local_request_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=agent_id,
                status=op["status"],
                bridge_request_id=bridge_rid,
                bridge_event_id=op.get("bridge_event_id"),
                channel=op.get("channel"),
                conversation_id=op.get("conversation_id"),
                error_code="transport_unavailable",
                error_message="Dots transport unavailable for this account",
            )

        req_deadline = time.monotonic() + max(0.05, float(request_timeout_s))
        try:
            rem = max(0.05, req_deadline - time.monotonic())
            msg_data = await asyncio.wait_for(t.get_message(ag.account_id, bridge_rid, timeout=rem), timeout=rem)
        except asyncio.TimeoutError:
            return OperationResult(
                local_request_id=local_request_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=agent_id,
                status=op["status"],
                bridge_request_id=bridge_rid,
                bridge_event_id=op.get("bridge_event_id"),
                channel=op.get("channel"),
                conversation_id=op.get("conversation_id"),
                error_code="wait_timeout",
                error_message="Timed out observing message status",
            )
        except (DefinitiveTransportError, IndeterminateTransportError) as exc:
            code, msg = sanitize_error(exc.code, exc.message)
            return OperationResult(
                local_request_id=local_request_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id,
                agent_id=agent_id,
                status=op["status"],
                bridge_request_id=bridge_rid,
                bridge_event_id=op.get("bridge_event_id"),
                channel=op.get("channel"),
                conversation_id=op.get("conversation_id"),
                error_code=code,
                error_message=msg,
            )

        responses_list: list[dict[str, Any]] = []
        rem_resp = req_deadline - time.monotonic()
        if rem_resp > 0.05:
            try:
                resp_data = await asyncio.wait_for(
                    t.list_responses(ag.account_id, bridge_rid, timeout=rem_resp),
                    timeout=rem_resp,
                )
                responses_list = resp_data.get("messages", [])
            except Exception:
                responses_list = []

        new_status = _map_bridge_status(msg_data)
        reply_text = msg_data.get("reply")
        if reply_text is None and responses_list:
            for item in reversed(responses_list):
                if item.get("kind") == "reply" and isinstance(item.get("text"), str):
                    reply_text = item["text"]
                    new_status = OperationStatus.RESPONSE_RECEIVED.value
                    break

        self.registry.update_operation_status(
            local_request_id,
            new_status,
            bridge_request_id=bridge_rid,
            bridge_event_id=msg_data.get("event_id") or op.get("bridge_event_id"),
            delivery_status=msg_data.get("delivery_status"),
            reply_status=msg_data.get("reply_status"),
            reply_text=reply_text,
        )

        return OperationResult(
            local_request_id=local_request_id,
            provider=Provider.OPENAI_DOTS,
            account_id=ag.account_id,
            agent_id=agent_id,
            status=new_status,
            bridge_request_id=bridge_rid,
            bridge_event_id=msg_data.get("event_id") or op.get("bridge_event_id"),
            native_message_id=op.get("native_message_id"),
            channel=msg_data.get("channel") or op.get("channel"),
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=msg_data.get("delivery_status"),
            reply_status=msg_data.get("reply_status"),
            reply=reply_text,
            responses=responses_list,
        )

    async def wait_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        timeout_s: int = 60,
        poll_interval_s: float = 0.25,
    ) -> OperationResult:
        deadline = time.monotonic() + max(0.05, float(timeout_s))
        terminal = {
            OperationStatus.RESPONSE_RECEIVED.value,
            OperationStatus.DEFINITIVELY_FAILED.value,
            OperationStatus.REJECTED_BEFORE_DISPATCH.value,
            OperationStatus.UNSUPPORTED.value,
            OperationStatus.REVOKED.value,
        }
        last: Optional[OperationResult] = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                last = await asyncio.wait_for(
                    self.get_result(agent_id, local_request_id, request_timeout_s=remaining),
                    timeout=remaining,
                )
            except asyncio.TimeoutError:
                break
            if last.status in terminal:
                return last
            sleep_for = min(poll_interval_s, deadline - time.monotonic())
            if sleep_for <= 0:
                break
            await asyncio.sleep(sleep_for)

        if last is None:
            op = self.registry.get_operation(local_request_id) or {}
            ag = self.registry.get_agent(agent_id)
            last = OperationResult(
                local_request_id=local_request_id,
                provider=Provider.OPENAI_DOTS,
                account_id=ag.account_id if ag else "",
                agent_id=agent_id,
                status=op.get("status", OperationStatus.QUEUED_BY_BRIDGE.value),
                bridge_request_id=op.get("bridge_request_id"),
                bridge_event_id=op.get("bridge_event_id"),
                channel=op.get("channel"),
                conversation_id=op.get("conversation_id"),
            )
        if last.status not in terminal:
            last.error_code = "wait_timeout"
            last.error_message = f"No terminal reply observed within {timeout_s}s"
        return last

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            return NativeOperationResult(success=False, operation=request.operation, error="unknown agent")
        if request.operation in ("get_message", "list_responses"):
            local_rid = request.params.get("local_request_id")
            if not local_rid:
                return NativeOperationResult(success=False, operation=request.operation, error="local_request_id is required")
            try:
                res = await self.get_result(request.agent_id, local_rid)
            except PermissionError:
                return NativeOperationResult(success=False, operation=request.operation, error="unknown or unauthorized operation")
            except Exception:
                return NativeOperationResult(success=False, operation=request.operation, error="operation failed")
            if not res.bridge_request_id:
                return NativeOperationResult(success=False, operation=request.operation, error="operation not dispatched")
            if res.error_code:
                return NativeOperationResult(success=False, operation=request.operation, error=res.error_code)
            if request.operation == "get_message":
                return NativeOperationResult(
                    success=True,
                    operation=request.operation,
                    native_id=res.bridge_request_id,
                    data={
                        "local_request_id": res.local_request_id,
                        "request_id": res.bridge_request_id,
                        "event_id": res.bridge_event_id,
                        "channel": res.channel,
                        "status": res.status,
                        "delivery_status": res.delivery_status,
                        "reply_status": res.reply_status,
                        "reply": res.reply,
                    },
                )
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                native_id=res.bridge_request_id,
                data={"messages": res.responses},
            )
        if request.operation == "list_history":
            t = self._get_transport(ag.account_id)
            if not isinstance(t, NativeDotsTransport):
                return NativeOperationResult(
                    success=False,
                    operation=request.operation,
                    error="conversation_history is only supported on native Dots transport",
                )
            limit = int(request.params.get("limit") or 32)
            after = request.params.get("after")
            try:
                items = await t.list_history(limit=limit, after=after)
            except (DefinitiveTransportError, IndeterminateTransportError) as exc:
                return NativeOperationResult(success=False, operation=request.operation, error=exc.code)
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                native_id=t.messaging_room_id,
                data={"room_id": t.messaging_room_id, "messages": items},
            )
        return NativeOperationResult(success=False, operation=request.operation, error="unsupported native operation")
