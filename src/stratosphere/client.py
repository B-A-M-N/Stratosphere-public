"""HTTP client SDK for Stratosphere."""

from __future__ import annotations

from typing import Any, Optional
import httpx


class StratosphereClient:
    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8799",
        token: Optional[str] = None,
        *,
        transport: Optional[httpx.BaseTransport] = None,
        timeout: float = 60.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._transport = transport
        self._timeout = timeout

    def _client(self, timeout: Optional[float] = None) -> httpx.Client:
        kwargs: dict[str, Any] = {
            "base_url": self.base_url,
            "headers": self.headers,
            "timeout": timeout or self._timeout,
            "follow_redirects": False,
            "trust_env": False,
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.Client(**kwargs)

    def health(self) -> dict:
        with self._client() as c:
            r = c.get("/v1/health")
            r.raise_for_status()
            return r.json()

    def list_accounts(self, provider: Optional[str] = None) -> list[dict]:
        params = {"provider": provider} if provider else {}
        with self._client() as c:
            r = c.get("/v1/accounts", params=params)
            r.raise_for_status()
            return r.json()["accounts"]

    def enroll(self, provider: str, alias: str, credentials: dict) -> dict:
        with self._client() as c:
            r = c.post(
                "/v1/accounts/enroll",
                json={"provider": provider, "alias": alias, "credentials": credentials},
            )
            r.raise_for_status()
            return r.json()

    def verify_account(self, account_id: str, *, run_challenge: bool = False, challenge_timeout_s: int = 30) -> dict:
        with self._client(timeout=max(self._timeout, challenge_timeout_s + 15)) as c:
            r = c.post(
                f"/v1/accounts/{account_id}/verify",
                json={"run_challenge": run_challenge, "challenge_timeout_s": challenge_timeout_s},
            )
            r.raise_for_status()
            return r.json()

    def disable_account(self, account_id: str, *, reason: str = "operator_disabled") -> dict:
        with self._client() as c:
            r = c.post(f"/v1/accounts/{account_id}/disable", json={"reason": reason})
            r.raise_for_status()
            return r.json()

    def delete_account(self, account_id: str) -> dict:
        with self._client() as c:
            r = c.delete(f"/v1/accounts/{account_id}")
            r.raise_for_status()
            return r.json()

    def create_token(
        self,
        label: str,
        allowed_agent_ids: list[str],
        *,
        scopes: Optional[list[str]] = None,
    ) -> dict:
        payload: dict[str, Any] = {"label": label, "allowed_agent_ids": allowed_agent_ids}
        if scopes is not None:
            payload["scopes"] = scopes
        with self._client() as c:
            r = c.post("/v1/tokens", json=payload)
            r.raise_for_status()
            return r.json()

    def list_tokens(self) -> list[dict]:
        with self._client() as c:
            r = c.get("/v1/tokens")
            r.raise_for_status()
            return r.json()["tokens"]

    def revoke_token(self, token_id: str) -> dict:
        with self._client() as c:
            r = c.delete(f"/v1/tokens/{token_id}")
            r.raise_for_status()
            return r.json()

    def list_agents(self, account_id: Optional[str] = None) -> list[dict]:
        params = {"account_id": account_id} if account_id else {}
        with self._client() as c:
            r = c.get("/v1/agents", params=params)
            r.raise_for_status()
            return r.json()["agents"]

    def send(self, agent_id: str, content: str, **kw) -> dict:
        timeout = kw.get("timeout_s", 60)
        with self._client(timeout=max(self._timeout, timeout + 15)) as c:
            r = c.post(f"/v1/agents/{agent_id}/messages", json={"content": content, **kw})
            r.raise_for_status()
            return r.json()

    def result(self, agent_id: str, local_request_id: str) -> dict:
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/results/{local_request_id}")
            r.raise_for_status()
            return r.json()

    def wait(self, agent_id: str, local_request_id: str, *, timeout_s: int = 60) -> dict:
        with self._client(timeout=max(self._timeout, timeout_s + 15)) as c:
            r = c.post(f"/v1/agents/{agent_id}/results/{local_request_id}/wait", json={"timeout_s": timeout_s})
            r.raise_for_status()
            return r.json()

    def cancel(self, agent_id: str, local_request_id: str) -> dict:
        with self._client() as c:
            r = c.post(f"/v1/agents/{agent_id}/cancel", json={"local_request_id": local_request_id})
            r.raise_for_status()
            return r.json()

    def steer(
        self,
        agent_id: str,
        conversation_id: str,
        target_local_request_id: str,
        content: str,
        *,
        idempotency_key: str,
        correlation_id: Optional[str] = None,
    ) -> dict:
        payload: dict[str, Any] = {
            "channel": "steer",
            "conversation_id": conversation_id,
            "target_local_request_id": target_local_request_id,
            "content": content,
            "idempotency_key": idempotency_key,
        }
        if correlation_id is not None:
            payload["correlation_id"] = correlation_id
        with self._client() as c:
            r = c.post(f"/v1/agents/{agent_id}/messages", json=payload)
            r.raise_for_status()
            return r.json()

    def sessions(self, agent_id: str, conversation_id: Optional[str] = None) -> dict:
        params: dict[str, Any] = {}
        if conversation_id:
            params["conversation_id"] = conversation_id
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/sessions", params=params)
            r.raise_for_status()
            return r.json()

    def history(self, agent_id: str, conversation_id: Optional[str] = None, limit: int = 50) -> dict:
        params: dict[str, Any] = {"limit": limit}
        if conversation_id:
            params["conversation_id"] = conversation_id
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/messages", params=params)
            r.raise_for_status()
            return r.json()

    def conversations(self, agent_id: str, limit: int = 50) -> dict:
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/conversations", params={"limit": limit})
            r.raise_for_status()
            return r.json()

    def capabilities(self, agent_id: str) -> dict:
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/capabilities")
            r.raise_for_status()
            return r.json()

    def health_agent(self, agent_id: str) -> dict:
        with self._client() as c:
            r = c.get(f"/v1/agents/{agent_id}/health")
            r.raise_for_status()
            return r.json()

    def list_unresolved(self, *, account_id: Optional[str] = None, agent_id: Optional[str] = None) -> list[dict]:
        params = {}
        if account_id:
            params["account_id"] = account_id
        if agent_id:
            params["agent_id"] = agent_id
        with self._client() as c:
            r = c.get("/v1/operations/unresolved", params=params)
            r.raise_for_status()
            return r.json()["operations"]

    def abandon_operation(self, local_request_id: str, *, reason: str = "operator_abandoned_local_observation") -> dict:
        with self._client() as c:
            r = c.post(f"/v1/operations/{local_request_id}/abandon", json={"reason": reason})
            r.raise_for_status()
            return r.json()
