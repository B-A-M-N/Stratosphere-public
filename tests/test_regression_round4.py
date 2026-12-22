import asyncio
import httpx

from stratosphere.registry import Registry
from stratosphere.credentials import CredentialStore
from stratosphere.adapters.openai_dots import DotsAdapter, _transport_for_account
from stratosphere.adapters.meta_muse import MuseAdapter, _transport_for_account as muse_transport_for_account
from stratosphere.models import AuthRequest, Provider, SendRequest, NativeOperationRequest


def _mock_dots_transport(sub_id: str, channel: str = "default", on_post=None):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": sub_id, "channel": channel}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            if on_post:
                on_post(request)
            return httpx.Response(202, json={"request_id": "req-1", "subscription_id": sub_id, "channel": channel})
        if request.method == "GET" and request.url.path == "/api/messages/req-1":
            return httpx.Response(200, json={"request_id": "req-1", "subscription_id": sub_id, "channel": channel})
        if request.method == "GET" and request.url.path == "/api/messages/req-1/responses":
            return httpx.Response(200, json={"messages": []})
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def _enroll_dots(ad, alias, creds_extra=None):
    creds = {
        "bridge_url": "https://bridge.example",
        "bridge_api_key": "key",
        "consumer_id": f"c-{alias}",
        "subscription_id": f"s-{alias}",
    }
    if creds_extra:
        creds.update(creds_extra)
    res = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.OPENAI_DOTS, alias=alias, credentials=creds)))
    assert res.success, res.error
    ags = asyncio.run(ad.discover_agents(res.account_id))
    return res.account_id, ags[0].agent_id


def test_dots_missing_binding_fails_closed(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    monkeypatch.setenv("STRATOSPHERE_DOTS_BRIDGE_URL", "https://global.example")
    monkeypatch.setenv("STRATOSPHERE_DOTS_BRIDGE_API_KEY", "globalkey")
    monkeypatch.setenv("STRATOSPHERE_DOTS_CONSUMER_ID", "globalc")
    monkeypatch.setenv("STRATOSPHERE_DOTS_SUBSCRIPTION_ID", "globals")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds)
    res = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="a",
                credentials={
                    "bridge_url": "https://bridge.example",
                    "bridge_api_key": "key",
                    "consumer_id": "c-a",
                    "subscription_id": None,
                },
            )
        )
    )
    assert res.success is False
    assert res.verified is False
    assert reg.list_accounts(Provider.OPENAI_DOTS) == []
    reg.close()


def test_dots_three_missing_individual_configs(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds)
    for alias, missing in [("a", "consumer_id"), ("b", "subscription_id"), ("c", "bridge_api_key")]:
        creds_in = {
            "bridge_url": "https://bridge.example",
            "bridge_api_key": "key",
            "consumer_id": f"c-{alias}",
            "subscription_id": f"s-{alias}",
        }
        creds_in.pop(missing)
        res = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.OPENAI_DOTS, alias=alias, credentials=creds_in)))
        assert res.success is False
        assert res.verified is False
    assert reg.list_accounts(Provider.OPENAI_DOTS) == []
    reg.close()


def test_invoke_native_requires_local_operation(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: _mock_dots_transport("s-a"))
    _acc, agent = _enroll_dots(ad, "a")
    res = asyncio.run(
        ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="get_message", params={"request_id": "req_arbitrary"}))
    )
    assert res.success is False
    reg.close()


def test_provider_acknowledged_false(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: _mock_dots_transport("s-a"))
    _acc, agent = _enroll_dots(ad, "a")
    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi")))
    assert receipt.accepted is True
    assert receipt.provider_acknowledged is False
    assert receipt.queued is True
    assert receipt.status == "queued_by_bridge"
    reg.close()


def test_operation_persisted_before_dispatch(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    saw_pending = []

    def check_pending(_req):
        ops = reg._conn.execute("SELECT status FROM operations").fetchall()
        saw_pending.append(any(r[0] == "pending_dispatch" for r in ops))

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: _mock_dots_transport("s-a", on_post=check_pending))
    _acc, agent = _enroll_dots(ad, "a")
    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi")))
    assert saw_pending == [True]
    op = reg.get_operation(receipt.local_request_id)
    assert op is not None
    assert op["status"] == "queued_by_bridge"
    reg.close()


def test_account_deletion_cleanup(tmp_path, monkeypatch):
    monkeypatch.setenv("STRATOSPHERE_DOTS_ALLOWED_HOSTS", "bridge.example")
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: _mock_dots_transport("s-a"))
    acc, agent = _enroll_dots(ad, "a")
    reg.record_operation("lr1", "openai-dots", acc, agent, None, "conv1", "queued_by_bridge", bridge_request_id="req1")
    reg.delete_account(acc)
    assert reg.get_account(acc) is None
    assert reg.get_agent(agent) is None
    assert reg.get_operation("lr1") is None
    reg.close()


def test_muse_missing_profile_fails_closed(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ma = MuseAdapter(reg, creds)
    res = asyncio.run(ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="m", credentials={"cookie": "c"})))
    assert res.verified is False
    t = muse_transport_for_account(reg, creds, res.account_id)
    assert t.__class__.__name__ == "NullMuseTransport"
    reg.close()
