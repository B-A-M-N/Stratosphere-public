import asyncio
import threading
import httpx
from fastapi.testclient import TestClient

from stratosphere.registry import Registry
from stratosphere.credentials import CredentialStore
from stratosphere.adapters.openai_dots import DotsAdapter
from stratosphere.models import AuthRequest, Provider, SendRequest
from stratosphere.service import app


def test_dots_multi_account_transport_isolation(tmp_path, monkeypatch):
    monkeypatch.setenv(
        "STRATOSPHERE_DOTS_ALLOWED_HOSTS",
        "bridge-a.example,bridge-b.example,bridge-c.example",
    )
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    captured = []

    def handler(request: httpx.Request) -> httpx.Response:
        origin = f"{request.url.scheme}://{request.url.host}"
        alias = request.url.host.split(".")[0].split("-")[1]
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": f"sub-{alias}", "channel": "default"}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            body = request.read().decode()
            captured.append((origin, request.headers.get("Authorization"), body))
            return httpx.Response(
                202,
                json={"request_id": f"req-{len(captured)}", "subscription_id": f"sub-{alias}", "channel": "default"},
            )
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _url: httpx.MockTransport(handler))
    accounts = []
    for alias in ["a", "b", "c"]:
        res = asyncio.run(
            ad.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias=alias,
                    credentials={
                        "bridge_url": f"https://bridge-{alias}.example",
                        "bridge_api_key": f"key-{alias}",
                        "consumer_id": f"consumer-{alias}",
                        "subscription_id": f"sub-{alias}",
                    },
                )
            )
        )
        assert res.success is True
        assert res.verified is True
        accounts.append((res.account_id, alias))

    agents = []
    for acc_id, alias in accounts:
        ags = asyncio.run(ad.discover_agents(acc_id))
        agents.append((ags[0].agent_id, alias))

    for agent_id, alias in agents:
        receipt = asyncio.run(ad.send(SendRequest(agent_id=agent_id, content=f"msg-{alias}")))
        assert receipt.accepted is True
        assert receipt.bridge_request_id is not None

    assert len(captured) == 3
    urls = [c[0] for c in captured]
    auths = [c[1] for c in captured]
    assert len(set(urls)) == 3
    assert len(set(auths)) == 3
    reg.close()


def test_dots_auth_fail_closed(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds)
    res = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.OPENAI_DOTS, alias="x", credentials={"session_token": "fake"})))
    assert res.success is False
    assert res.verified is False
    assert res.error_code == "legacy_credentials_unsupported"
    assert reg.list_accounts(Provider.OPENAI_DOTS) == []
    reg.close()


def test_dots_http_rejects_empty_response(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-x", "channel": "default"}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            return httpx.Response(200, json={})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _url: httpx.MockTransport(handler))
    res = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="x",
                credentials={
                    "bridge_url": "https://bridge.example",
                    "bridge_api_key": "key",
                    "consumer_id": "consumer-x",
                    "subscription_id": "sub-x",
                },
            )
        )
    )
    assert res.verified is True
    ags = asyncio.run(ad.discover_agents(res.account_id))
    receipt = asyncio.run(ad.send(SendRequest(agent_id=ags[0].agent_id, content="hi")))
    assert receipt.accepted is False
    assert receipt.status == "indeterminate_delivery"
    assert receipt.error_code == "missing_request_id"
    reg.close()


def test_registry_cross_ownership_rejected(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    from stratosphere.models import AccountIdentity, AgentIdentity
    from datetime import datetime, timezone

    reg.upsert_account(AccountIdentity(account_id="a1", provider=Provider.OPENAI_DOTS, alias="x", enrolled_at=datetime.now(timezone.utc)))
    raised = False
    try:
        reg.upsert_agent(AgentIdentity(agent_id="m1", provider=Provider.META_MUSE, account_id="a1", display_name="Muse"))
    except ValueError:
        raised = True
    assert raised
    reg.close()


def test_credential_store_concurrent_writes(tmp_path):
    store = CredentialStore(store_dir=tmp_path / "sec")
    errors = []

    def worker(i):
        try:
            store.put(f"ref-{i}", {"v": i})
        except Exception as e:
            errors.append(e)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    for i in range(10):
        assert store.get(f"ref-{i}") == {"v": i}


def test_service_auth_negative(monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_API_TOKEN", "secret")
    client = TestClient(app)
    r = client.get("/v1/accounts", headers={"Authorization": "Bearer wrong"})
    assert r.status_code == 401
    r2 = client.get("/v1/accounts")
    assert r2.status_code == 401
